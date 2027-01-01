#!/usr/bin/env node
// agent-runner CLI.
//
// Legacy surface (--version/--help/protocol) is unchanged. The submit
// commands (submit, status, list, wait, cancel, resume, transfer,
// retarget, capacity, drain, fleet)
// and the `mcp` stdio server all run through the typed SubmitClient over
// an injected transport: the loopback HTTP transport to the dispatcher
// daemon (`dispatcher --bind`, src/http.js) by default, or the fixture
// transport (`--fixture`, built from the golden consumer vectors); owner
// authentication comes from AGENT_RUNNER_GRANT_REFERENCE /
// AGENT_RUNNER_OWNER_ID (or --owner) and is never printed.

import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { join, resolve } from "node:path";
import {
  GOLDEN_VECTORS,
  LEADER_OWNER_PREFIX,
  PROTOCOL_ID,
  PROTOCOL_VERSION,
  createLeaderGrant,
  leaderGrantId,
  leaderOwnerId,
} from "../src/protocol.js";
import { createSubmitClient } from "../src/client.js";
import { createFixtureTransport } from "../src/fixture.js";
import { serveMcpStdio } from "../src/mcp.js";
import { createJobDispatcher } from "../src/jobs.js";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import {
  createLocalAdmissionGate,
  createOsHeadroomSampler,
  resolveHeadroomConfig,
} from "../src/headroom.js";
import { createLaunchAdapter, discoverLocalCapabilities } from "../src/adapters.js";
import { createLoginFingerprintReader } from "../src/usage-caps.js";
import { eligibilityAcrossNodes } from "../src/eligibility.js";
import { createLinuxBudget, createLinuxUnitLauncher, createSpawnRunner } from "../src/linux-budget.js";
import { createDarwinBudget, createDarwinLauncher, createMemoryPressureSampler } from "../src/darwin.js";
import { DEFAULT_DISPATCHER_ENDPOINT, createHttpNodeDispatcher, createHttpTransport } from "../src/http.js";
import { DECK_UUID_PATTERN, createGrantStore } from "../src/grants.js";
import {
  WorkerDeckError,
  createWorkerDeckStore,
  parseDeckCatalog,
  resolveDeckToken,
} from "../src/worker-decks.js";
import { createDeckKeyStore } from "../src/private-features.js";
import { createRepositoryCredentialStore, normalizeRepositoryPattern } from "../src/repository-credentials.js";
import { prepareJobSubmission } from "../src/contract.js";
import {
  DEFAULT_NODE_PROFILE,
  formatNodeProfileLines,
  runNodeProfileCheck,
} from "../src/node-profile.js";
import {
  defaultStateDir,
  dispatcherDbPath,
  ignoredDeckTokenFileNotice,
  nodeDeckOptions,
  resolveNodeDeckEndpoint,
  runNodeService,
  startDispatcherService,
  writePrivateFile,
} from "../src/service.js";

const FIXTURE_NOW = 1_700_000_000_000;

function packageVersion() {
  try {
    const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
    return typeof pkg.version === "string" && pkg.version.length > 0
      ? pkg.version
      : PROTOCOL_VERSION;
  } catch {
    return PROTOCOL_VERSION;
  }
}

const VERSION = packageVersion();

const USAGE = `agent-runner ${VERSION}

Usage: agent-runner [--version] [--help]
       agent-runner <command> [options] [--fixture]

Commands:
  --version, -v     Print the agent-runner version
  --help, -h        Show this help
  protocol          Print the protocol identifier (agent-runner/<version>)
  submit            Submit a job; prints run ID, queued reason and cursor
                    submit --dry-run --job <file>: validate + grant/deck check and
                    print the eligibility verdict, store nothing (nonzero exit on reject)
  status <runId>    Print a job status snapshot (--cursor also prints events)
  list              List jobs visible to the authenticated owner
  wait <runId>      Block until a terminal status, streaming events
  cancel <runId>    Cancel a job and print its terminal result
  resume <runId>    Print events after --cursor, then the next cursor
  transfer <runId>  Transfer ownership to --to (CAS on --expected-owner)
  retarget <runId>  Retarget the wake handle given by --wake-target
  capacity          Print aggregate node capacity
  drain             Drain a node (default node unless --node)
  fleet             Print the fleet snapshot as JSON (fleet --json);
                    with --events, print fleet health events after --cursor
  mcp               Serve leader MCP tools as JSON-RPC lines on stdio
  node run-one      Run one local pull worker from claim through cleanup
                    Production: --db <file> + already-enrolled --node/--credential
                    claims queued work with the real adapter + unit launcher.
                    --fixture: in-memory smoke fixture (golden job + fake CLI).
  node doctor       Run the shared node-profile check under this
                    process's job identity (tool/client versions, PATH,
                    writable home and scratch); prints one line per
                    check and exits nonzero when nonconforming.
                    --json prints the full report; --dispatcher fetches
                    the served profile (else the standalone default)
  dispatcher <verb> Operate a --db dispatcher file: enrol|claim|heartbeat|drain|undrain|status
  dispatcher --bind <host:port>
                    Run the dispatcher daemon (HTTP; state in
                    $AGENT_RUNNER_STATE_DIR or ~/.local/state/agent-runner;
                    RUNNER_WAKE_HOOK is the terminal-callback hook)
  node --name <node>
                    Run the pull-node daemon against the dispatcher
                    (--dispatcher, AGENT_RUNNER_DISPATCHER,
                    RUNNER_DISPATCHER_ENDPOINT or RUNNER_DISPATCHER_BIND;
                    default 127.0.0.1:2210); enrols once via the local
                    admin token and keeps its credential in the state dir.
                    On SIGTERM/SIGINT it stops claiming new work, keeps
                    heartbeating while in-flight runs finish (up to
                    AGENT_RUNNER_NODE_STOP_GRACE_MS, default 600000 ms),
                    then terminates any remaining runs and exits; a
                    second SIGTERM/SIGINT skips the remaining grace
  grant issue --owner leader:<name> --deck <deck> [--deck <worker>...] [--out <file>]
                    Mint (or rotate) a leader grant on the dispatcher
                    database; --out writes {"deckId","reference"} (0600)
                    --caller <deck> [--caller-name <name>] binds the grant
                    as a managed grant to its caller deck (NOT-1485)
                    --keep-if-unchanged keeps the existing reference when
                    the deck list and caller binding already match
  grant list | grant revoke --owner leader:<name>
  worker-decks <caller> [<worker>... | --clear] [--json] [--db <file>]
                    Show/replace/clear the shared worker-deck policy for
                    a caller deck on the dispatcher database. Output is
                    the caller-first [{id,name}...] array. Deck refs are
                    UUIDs, name=uuid / uuid=name pairs, or plain names
                    resolved via --catalog <file>. --init creates a
                    self-only row; --expected-revision <n> is a CAS write;
                    --meta wraps output as {revision, decks}
  worker-decks [--json] [--meta]
                    Leader read with owner credentials in the environment
                    (AGENT_RUNNER_OWNER_ID + AGENT_RUNNER_GRANT_REFERENCE):
                    the grant's caller policy intersected with the grant,
                    caller-first, from the dispatcher (workerDecks.list)
  worker-decks --export [--out <file>]
                    Export every caller policy (versioned contract)
  worker-decks --import <file|-> [--catalog <file>]
                    Atomically import a migration export (one transaction;
                    identical reruns are inert, conflicts roll back)
  worker-decks <caller> --refresh --catalog <file>
                    Refresh display names from the catalog by UUID
  deck-key set --deck <uuid>
                    Store the one standing Deck key for a deck UUID on the
                    dispatcher database; the key is read from stdin (never
                    argv) and replaces any key already stored for that deck
  deck-key list     List the deck UUIDs with a stored key and the time each
                    was set (never a key)
  deck-key remove --deck <uuid>
                    Remove the stored Deck key for a deck UUID
  repository-credential set --pattern <owner/repo|owner/*>
                    Store the operator repository credential for one
                    repository pattern on the dispatcher database; the
                    token is read from stdin (never argv) and replaces
                    any credential already stored for that pattern.
                    The matching credential rides the claiming node's
                    claim only; no match keeps the node login
  repository-credential list
                    List the stored repository patterns and the time
                    each was set (never a token)
  repository-credential remove --pattern <owner/repo|owner/*>
                    Remove the stored repository credential for a pattern
  admin drain <node-id>
                    Drain a named node from the dispatcher host (admin
                    token only; the node's credential stays on the node)
  admin undrain <node-id>
                    Undrain a named node from the dispatcher host (admin
                    token only)
  admin retire <node-id> [--force]
                    Retire a named node from the dispatcher host (admin
                    token only): clears its credential and peer binding
                    and clears its lost-node fleet incident. A node with
                    running jobs is refused unless --force is given (its
                    running jobs are then marked lost). Idempotent:
                    retiring an already-retired node succeeds again

Without --fixture, client commands talk to the dispatcher daemon
(--dispatcher <host:port>, AGENT_RUNNER_DISPATCHER, default 127.0.0.1:2210)
and authenticate with AGENT_RUNNER_OWNER_ID + AGENT_RUNNER_GRANT_REFERENCE
(+ AGENT_RUNNER_GRANT_ID / AGENT_RUNNER_LEADERS).

admin drain/undrain/retire run on the dispatcher host: they authenticate with
the dispatcher admin token from AGENT_RUNNER_ADMIN_TOKEN, else
<state dir>/admin-token ($AGENT_RUNNER_STATE_DIR or
~/.local/state/agent-runner), and take the endpoint from --dispatcher,
then AGENT_RUNNER_DISPATCHER / RUNNER_DISPATCHER_ENDPOINT, then
127.0.0.1:2210. The node's own credential is not used. Retire additionally
accepts --force to retire a busy node (marking its running jobs lost);
without it a busy node is refused and left untouched.

Submit options:
  --fixture                     Use the in-memory fixture transport
  --fixture-resume-unavailable  (fixture) mark every resume node unavailable
  --job <path|->                Job JSON file (default: golden edit fixture)
  --input-file <path>=<local>   (submit) stage a local file as the job's
                                  inputFiles entry for <path>; repeatable;
                                  the set must match inputFiles exactly
  --dry-run                      (submit) validate and apply the grant/deck check,
                                  print accept or the reject code, store nothing
  --cursor <cursor>             Resume event reading from this cursor
  --wake-target <ref>           Opaque wake handle, passed through untouched
  --owner <id>                  Authenticated owner id (env AGENT_RUNNER_OWNER_ID;
                                  leader:<name> selects a configured leader grant)
  --node <id>                   Node to drain / run (default node-vps-1 for node run-one)
  --to <ownerId>                New owner for transfer
  --expected-owner <ownerId>    Expected current owner for transfer CAS
  --db <path>                   Dispatcher SQLite file (node/dispatcher commands)
  --runtime <runtime>           Launch runtime for node run-one (default claude)
  --workspace <path>            Authorized workspace for node run-one (default cwd)
  --credential <ref>            Node credential (env AGENT_RUNNER_NODE_CREDENTIAL)
  --systemd-runner <path>       Test seam: executable substituted for systemctl/systemd-run
  --json                        Print JSON (fleet snapshot output)
  --events                      (fleet) print health events after --cursor
  --force                       (admin retire) retire a busy node, marking
                    its running jobs lost

Owner credential: AGENT_RUNNER_GRANT_REFERENCE selects the grant reference
for fixture authentication. It is never printed.
Configured leaders: AGENT_RUNNER_LEADERS lists <name>:<deck>[|<deck>...]
entries (comma-separated leaders, pipe-separated decks, trusted
provisioning configuration), each provisioned a deck-bound grant
(grant-leader-<name>-edit-1 for leader:<name>, authorized only for the
listed decks — first the leader's own deck, then owner-approved worker
decks); --owner leader:<name> selects that leader's grant, and
an unconfigured leader fails owner_unauthorized.
Examples (quote them so shells keep the separators together):
  AGENT_RUNNER_LEADERS='personal:leader|planner,other:second'
  AGENT_RUNNER_LEADERS='personal:leader'   (legacy: leader deck only)`;

class CliError extends Error {
  constructor(message, code = "invalid_argument") {
    super(message);
    this.code = code;
  }
}

function parseArgs(argv) {
  const positionals = [];
  const flags = {};
  const valueFlags = new Set(["--cursor", "--job", "--wake-target", "--owner", "--node", "--to", "--expected-owner", "--db", "--runtime", "--workspace", "--credential", "--systemd-runner", "--bind", "--name", "--dispatcher", "--out", "--caller", "--caller-name", "--expected-revision", "--catalog", "--import", "--pattern"]);
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--deck") {
      const value = argv[i + 1];
      if (value === undefined) throw new CliError(`missing value for ${arg}`);
      (flags.deck ??= []).push(value);
      i += 1;
    } else if (arg === "--input-file") {
      const value = argv[i + 1];
      if (value === undefined) throw new CliError(`missing value for ${arg}`);
      (flags.inputFile ??= []).push(value);
      i += 1;
    } else if (valueFlags.has(arg)) {
      const value = argv[i + 1];
      if (value === undefined) throw new CliError(`missing value for ${arg}`);
      flags[arg.slice(2)] = value;
      i += 1;
    } else if (arg === "--json") {
      flags.json = true;
    } else if (arg === "--clear") {
      flags.clear = true;
    } else if (arg === "--init") {
      flags.init = true;
    } else if (arg === "--refresh") {
      flags.refresh = true;
    } else if (arg === "--export") {
      flags.export = true;
    } else if (arg === "--meta") {
      flags.meta = true;
    } else if (arg === "--keep-if-unchanged") {
      flags.keepIfUnchanged = true;
    } else if (arg === "--events") {
      flags.events = true;
    } else if (arg === "--force") {
      flags.force = true;
    } else if (arg === "--fixture") {
      flags.fixture = true;
    } else if (arg === "--dry-run") {
      flags.dryRun = true;
    } else if (arg === "--fixture-resume-unavailable") {
      flags.fixtureResumeUnavailable = true;
    } else if (arg === "--version" || arg === "--help") {
      positionals.push(arg);
    } else if (arg.startsWith("--")) {
      throw new CliError(`unknown flag: ${arg}`);
    } else {
      positionals.push(arg);
    }
  }
  return { positionals, flags };
}

// Leaders the operator has configured for this process
// (AGENT_RUNNER_LEADERS: comma-separated `<name>:<deck>[|<deck>...]`
// entries — first the leader's own deck, then owner-approved worker
// decks). Only these get a provisioned leader grant, bound to the
// deckIds from this trusted configuration — never to a deck taken from
// a caller-supplied job. A caller-supplied `--owner leader:<name>` that
// is not configured here never mints a grant and fails closed, and an
// entry without a complete deck binding (or with an empty deck entry,
// as in `personal:leader|`) fails closed rather than
// falling back to any deck. Duplicate leader names are invalid.
function configuredLeaders() {
  const raw = process.env.AGENT_RUNNER_LEADERS;
  if (!raw) return [];
  const leaders = [];
  for (const part of raw.split(",")) {
    const entry = part.trim();
    if (!entry) {
      throw new CliError("AGENT_RUNNER_LEADERS must list <name>:<deck>[|<deck>...] entries separated by commas");
    }
    const separator = entry.indexOf(":");
    const name = separator > 0 ? entry.slice(0, separator).trim() : "";
    const decksPart = separator > 0 ? entry.slice(separator + 1) : "";
    const deckIds = decksPart ? decksPart.split("|").map((deck) => deck.trim()) : [];
    if (!name || deckIds.length === 0 || deckIds.some((deckId) => !deckId)) {
      throw new CliError(
        `AGENT_RUNNER_LEADERS entry must be <name>:<deck>[|<deck>...] with the leader's provisioned deck(s) and no empty deck entries: ${entry}`,
      );
    }
    try {
      leaderOwnerId(name);
    } catch {
      throw new CliError(`invalid leader name in AGENT_RUNNER_LEADERS: ${name}`);
    }
    if (leaders.some((leader) => leader.name === name)) {
      throw new CliError(`duplicate leader in AGENT_RUNNER_LEADERS: ${name}`);
    }
    leaders.push({ name, deckId: deckIds[0], deckIds });
  }
  return leaders;
}

function fixtureClient({ flags }) {
  const now = () => FIXTURE_NOW;
  const ownerId = flags.owner ?? process.env.AGENT_RUNNER_OWNER_ID ?? undefined;
  const envReference = process.env.AGENT_RUNNER_GRANT_REFERENCE;
  // Provision one distinct, edit-scoped, deck-bound grant per configured
  // leader and seed them into the fixture Runner, which recognizes each
  // through the same subject/reference/scope/deck check as the golden
  // deck grants. The
  // fixture reference is a public test double (like the golden grant
  // references); the selected grant's reference is overridden by
  // AGENT_RUNNER_GRANT_REFERENCE on both sides when it is set.
  const leaderGrants = configuredLeaders().map(({ name, deckIds }) => structuredClone(createLeaderGrant(name, {
    reference: `grant-ref-leader-${name}-edit-1`,
    deckIds,
    issuedAt: FIXTURE_NOW,
    expiresAt: FIXTURE_NOW + 3_600_000,
    now,
  })));
  let grant;
  if (ownerId !== undefined && ownerId.startsWith(LEADER_OWNER_PREFIX)) {
    const selected = leaderGrants.find((candidate) => candidate.subject?.id === ownerId);
    if (!selected) throw new CliError("owner authentication failed", "owner_unauthorized");
    grant = selected;
    if (envReference) grant.reference = envReference;
  } else {
    grant = structuredClone(GOLDEN_VECTORS.deckEditGrant);
    if (envReference) grant.reference = envReference;
  }
  const transport = createFixtureTransport({
    now,
    availableResumeNodes: flags.fixtureResumeUnavailable ? [] : undefined,
    additionalGrants: leaderGrants,
  });
  return createSubmitClient({
    transport,
    now,
    grant,
    ownerId,
  });
}

function dispatcherEndpoint(flags) {
  return flags.dispatcher
    ?? process.env.AGENT_RUNNER_DISPATCHER
    ?? DEFAULT_DISPATCHER_ENDPOINT;
}

// Production client: the HTTP transport to the dispatcher daemon
// (--dispatcher, else AGENT_RUNNER_DISPATCHER, else 127.0.0.1:2210).
// A configured leader (AGENT_RUNNER_LEADERS) authenticates with its full
// deck-bound grant, so deck mismatches fail locally first; any other owner
// presents the opaque AGENT_RUNNER_GRANT_ID + AGENT_RUNNER_GRANT_REFERENCE
// credential. The dispatcher verifies the reference against its grant
// registry either way and rebuilds the deck binding from it.
function httpClient({ flags }) {
  const ownerId = flags.owner ?? process.env.AGENT_RUNNER_OWNER_ID ?? undefined;
  const reference = process.env.AGENT_RUNNER_GRANT_REFERENCE;
  if (!ownerId) throw new CliError("owner authentication required: set AGENT_RUNNER_OWNER_ID or --owner", "owner_unauthorized");
  if (!reference) throw new CliError("owner authentication required: AGENT_RUNNER_GRANT_REFERENCE is not set", "owner_unauthorized");
  const transport = createHttpTransport({ endpoint: dispatcherEndpoint(flags) });
  if (ownerId.startsWith(LEADER_OWNER_PREFIX)) {
    const name = ownerId.slice(LEADER_OWNER_PREFIX.length);
    const configured = configuredLeaders().find((leader) => leader.name === name);
    if (configured) {
      const grant = createLeaderGrant(name, { reference, deckIds: configured.deckIds });
      const envGrantId = process.env.AGENT_RUNNER_GRANT_ID;
      if (envGrantId && envGrantId !== grant.id) throw new CliError("owner authentication failed", "owner_unauthorized");
      return createSubmitClient({ transport, grant, ownerId });
    }
  }
  const grantId = process.env.AGENT_RUNNER_GRANT_ID
    ?? (ownerId.startsWith(LEADER_OWNER_PREFIX) ? leaderGrantId(ownerId.slice(LEADER_OWNER_PREFIX.length)) : undefined);
  if (!grantId) throw new CliError("owner authentication required: AGENT_RUNNER_GRANT_ID is not set", "owner_unauthorized");
  return createSubmitClient({ transport, ownerId, grantId, authReference: reference });
}

function submitClient({ flags }) {
  if (flags.fixture || process.env.AGENT_RUNNER_TRANSPORT === "fixture") return fixtureClient({ flags });
  return httpClient({ flags });
}

function stateDir() {
  return defaultStateDir(process.env);
}

function untilSignal() {
  const controller = new AbortController();
  for (const sig of ["SIGTERM", "SIGINT"]) process.once(sig, () => controller.abort());
  return controller.signal;
}

// Two-stage stop signals for the pull-node daemon: the first
// SIGTERM/SIGINT aborts `signal` (stop claiming; drain in-flight runs
// within the stop grace), the second aborts `forceSignal` (skip the
// grace and terminate now), and any further signal exits the process
// outright. The listeners stay installed (process.on, not once) so the
// default exit-on-signal behaviour never fires mid-drain — shutdown is
// owned by runNodeService, and runNodeDaemon exits explicitly when it
// returns, so this process is never alive but heartbeat-less.
function nodeStopSignals() {
  const signal = new AbortController();
  const forceSignal = new AbortController();
  let received = 0;
  const handler = () => {
    received += 1;
    if (received === 1) signal.abort();
    else if (received === 2) forceSignal.abort();
    else process.exit(143);
  };
  for (const sig of ["SIGTERM", "SIGINT"]) process.on(sig, handler);
  return { signal: signal.signal, forceSignal: forceSignal.signal };
}

async function runDispatcherDaemon(flags) {
  let service;
  try {
    service = await startDispatcherService({
      bind: flags.bind,
      stateDir: stateDir(),
      dbPath: flags.db,
      // The daemon's default host is the host it runs on, mirroring the
      // pull node's enrolment labels (`defaultLabels` in src/service.js:
      // mac on darwin, vps elsewhere). Without this the dispatcher would
      // always default to vps, so a co-located dispatcher+node pair on a
      // Mac could never schedule an unpinned job (host mismatch), while
      // the same pair on Linux happened to match. Production VPS
      // dispatchers are unaffected (linux still defaults to vps);
      // programmatic `startDispatcherService` callers keep the explicit
      // `dispatcherHost` option and its vps default.
      dispatcherHost: process.platform === "darwin" ? "mac" : "vps",
    });
  } catch (error) {
    if (error instanceof TypeError) throw new CliError(error.message);
    throw error;
  }
  const signal = untilSignal();
  await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
  // Exit promptly and explicitly (NOT-1844), mirroring `runNodeDaemon`:
  // after SIGTERM the daemon must not stay alive (heartbeat-less and
  // lease-blind) because some handle still holds the event loop — a
  // parked 60s long-poll wait timer, an in-flight callback delivery, a
  // sweep in progress, or anything not yet enumerated. Bound the
  // graceful close, then exit outright: systemd's stop timeout must
  // never be the thing that ends this process.
  let closeTimer;
  const closeTimedOut = new Promise((resolve) => {
    closeTimer = setTimeout(() => resolve("timeout"), 3_000);
  });
  const closeResult = await Promise.race([
    service.close().then(() => "closed", () => "error"),
    closeTimedOut,
  ]);
  clearTimeout(closeTimer);
  process.exit(closeResult === "error" ? 1 : 0);
}

async function runNodeDaemon(flags) {
  const { signal, forceSignal } = nodeStopSignals();
  try {
    await runNodeService({
      name: flags.name,
      endpoint: flags.dispatcher
        ?? process.env.AGENT_RUNNER_DISPATCHER
        ?? process.env.RUNNER_DISPATCHER_ENDPOINT
        ?? process.env.RUNNER_DISPATCHER_BIND
        ?? DEFAULT_DISPATCHER_ENDPOINT,
      stateDir: stateDir(),
      workspaces: flags.workspace ? [resolve(flags.workspace)] : undefined,
      defaultRuntime: flags.runtime ?? "claude",
      signal,
      forceSignal,
    });
  } catch (error) {
    if (error instanceof TypeError) throw new CliError(error.message);
    throw error;
  }
  // Explicit exit once the node service has returned (heartbeats stop
  // only immediately before this): lingering handles or detached run
  // children must never keep a stopped node process alive-and-silent,
  // so launchd KeepAlive can start a fresh node.
  process.exit(0);
}

// Operator grant registry on the dispatcher database.
function runGrantCommand(rest, flags) {
  const [sub] = rest;
  const store = createGrantStore({ path: flags.db ?? dispatcherDbPath(stateDir()) });
  try {
    switch (sub) {
      case "issue": {
        if (!flags.owner) throw new CliError("grant issue requires --owner leader:<name>");
        let issued;
        const binding = {
          ownerId: flags.owner,
          deckIds: flags.deck ?? [],
          ...(flags.caller ? { callerId: flags.caller, ...(flags["caller-name"] ? { callerName: flags["caller-name"] } : {}) } : {}),
        };
        try {
          issued = flags.keepIfUnchanged ? store.ensure(binding) : store.issue(binding);
        } catch (error) {
          throw new CliError(error.message, error?.code ?? "invalid_argument");
        }
        if (flags.keepIfUnchanged && issued.unchanged) {
          const kept = {
            ownerId: issued.ownerId, grantId: issued.grantId, deckIds: issued.deckIds,
            ...(issued.callerId ? { callerId: issued.callerId } : {}), unchanged: true,
          };
          if (flags.out) {
            print({ ...kept, out: resolve(flags.out) });
          } else {
            print(kept);
          }
          return 0;
        }
        const config = { deckId: issued.deckId, reference: issued.reference };
        if (flags.out) {
          writePrivateFile(resolve(flags.out), `${JSON.stringify(config)}\n`);
          print({ ownerId: issued.ownerId, grantId: issued.grantId, deckIds: issued.deckIds, ...(issued.callerId ? { callerId: issued.callerId } : {}), out: resolve(flags.out) });
        } else {
          print({ ownerId: issued.ownerId, grantId: issued.grantId, deckIds: issued.deckIds, ...(issued.callerId ? { callerId: issued.callerId } : {}), ...config });
        }
        return 0;
      }
      case "list":
        print({ grants: store.list() });
        return 0;
      case "revoke":
        if (!flags.owner) throw new CliError("grant revoke requires --owner leader:<name>");
        print({ ownerId: flags.owner, revoked: store.revoke({ ownerId: flags.owner }) });
        return 0;
      default:
        throw new CliError("grant requires one of: issue, list, revoke");
    }
  } finally {
    store.close();
  }
}

// Local worker-deck policy administration on the dispatcher database
// (NOT-1485). Names are resolved only from validated pairs or the
// supplied versioned catalog — box's admin integration resolves names
// through the authenticated Deck catalog and invokes this CLI with the
// results; Runner itself never looks names up. Show/replace/clear print
// the caller-first [{id, name}...] JSON array (the legacy Deck CLI
// shape); --meta wraps it with the revision for CAS reconciliation.
//
// With no caller, no --export/--import and no --db, and owner credentials
// in the environment (AGENT_RUNNER_GRANT_REFERENCE, as for submit), the
// command is the leader's scoped read instead: the owner RPC
// workerDecks.list on the dispatcher. The caller comes from the grant,
// never from argv, and the answer is caller policy ∩ grant, caller-first.
async function runWorkerDecksOwnerRead(flags) {
  for (const flag of ["clear", "init", "refresh", "catalog", "expected-revision", "out"]) {
    if (flags[flag] !== undefined) {
      throw new CliError(`worker-decks --${flag} needs a caller deck; the grant-scoped read takes no write flags`);
    }
  }
  const client = submitClient({ flags });
  try {
    const scoped = await client.listWorkerDecks();
    if (flags.meta) {
      print({ callerId: scoped.callerId, revision: scoped.revision, decks: scoped.decks });
    } else {
      print(scoped.decks);
    }
    return 0;
  } finally {
    client.close();
  }
}

function runWorkerDecksCommand(rest, flags) {
  if (rest.length === 0 && !flags.export && flags.import === undefined && flags.db === undefined
      && process.env.AGENT_RUNNER_GRANT_REFERENCE) {
    return runWorkerDecksOwnerRead(flags);
  }
  const loadCatalog = () => {
    if (!flags.catalog) return null;
    const text = readFileSync(resolve(flags.catalog), "utf8");
    let parsed;
    try {
      parsed = JSON.parse(text);
    } catch {
      throw new CliError(`deck catalog ${flags.catalog} is not valid JSON`);
    }
    try {
      return parseDeckCatalog(parsed);
    } catch (error) {
      throw new CliError(error.message, error?.code ?? "validation");
    }
  };
  const expectedRevision = () => {
    if (flags["expected-revision"] === undefined) return undefined;
    const value = Number(flags["expected-revision"]);
    if (!Number.isInteger(value) || value < 0) {
      throw new CliError("--expected-revision must be a non-negative integer");
    }
    return value;
  };
  const store = createWorkerDeckStore({ path: flags.db ?? dispatcherDbPath(stateDir()) });
  try {
    const printPolicy = (record) => {
      if (flags.meta) {
        print({ caller: record.caller, revision: record.revision, decks: record.decks });
      } else {
        print(record.decks);
      }
    };
    if (flags.export) {
      if (rest.length > 0) throw new CliError("worker-decks --export takes no caller argument");
      const exported = store.exportAll();
      if (flags.out) {
        writePrivateFile(resolve(flags.out), `${JSON.stringify(exported, null, 2)}\n`);
        print({ out: resolve(flags.out), callers: exported.callers.length });
      } else {
        print(exported);
      }
      return 0;
    }
    if (flags.import !== undefined) {
      if (rest.length > 0) throw new CliError("worker-decks --import takes no caller argument (the file carries every caller)");
      const text = flags.import === "-" ? readFileSync(0, "utf8") : readFileSync(resolve(flags.import), "utf8");
      let payload;
      try {
        payload = JSON.parse(text);
      } catch {
        throw new CliError("worker-deck import file is not valid JSON");
      }
      let result;
      try {
        result = store.importAll(payload, { catalog: loadCatalog() });
      } catch (error) {
        if (error instanceof WorkerDeckError) throw new CliError(error.message, error.code);
        throw error;
      }
      print(result);
      return 0;
    }
    const [callerToken, ...workerTokens] = rest;
    if (!callerToken) {
      throw new CliError("worker-decks requires a caller deck (UUID, name=uuid, uuid=name, or catalog name), or --export/--import");
    }
    const catalog = loadCatalog();
    const resolveRef = (token) => {
      try {
        return resolveDeckToken(token, catalog);
      } catch (error) {
        if (error instanceof WorkerDeckError) throw new CliError(error.message, error.code);
        throw error;
      }
    };
    // A bare-UUID worker with no catalog is an unvalidated target: the
    // UUID might not exist (orphan), and the contract rejects missing
    // targets before writing. Writes must therefore carry either a
    // catalog (which validates the UUID) or a validated name=uuid pair.
    const resolveWorker = (token) => {
      if (!catalog && typeof token === "string" && DECK_UUID_PATTERN.test(token.trim())) {
        throw new CliError(
          `worker deck ${token.trim()} is a bare UUID with no deck catalog; supply --catalog <file> or a validated name=uuid pair before writing policy`,
          "worker_deck_unvalidated_target",
        );
      }
      return resolveRef(token);
    };
    const caller = resolveRef(callerToken);
    const revision = expectedRevision();
    try {
      if (flags.refresh) {
        if (workerTokens.length > 0 || flags.clear || flags.init) {
          throw new CliError("worker-decks --refresh takes only a caller (plus --catalog)");
        }
        if (!catalog) throw new CliError("worker-decks --refresh requires --catalog <file> with refreshed deck names");
        const [record] = store.refreshNames({ callerId: caller.id, catalog });
        printPolicy(record);
        return 0;
      }
      if (flags.init) {
        if (workerTokens.length > 0 || flags.clear) {
          throw new CliError("worker-decks --init creates a self-only row; combine it with no workers and no --clear");
        }
        printPolicy(store.init({ caller, expectedRevision: revision }));
        return 0;
      }
      if (flags.clear) {
        if (workerTokens.length > 0) throw new CliError("worker-decks --clear cannot be combined with worker arguments");
        printPolicy(store.replace({ caller, workers: [], expectedRevision: revision }));
        return 0;
      }
      if (workerTokens.length > 0) {
        printPolicy(store.replace({ caller, workers: workerTokens.map(resolveWorker), expectedRevision: revision }));
        return 0;
      }
      if (revision !== undefined) {
        throw new CliError("--expected-revision applies to writes (--init, replace, --clear), not show");
      }
      printPolicy(store.show({ callerId: caller.id }));
      return 0;
    } catch (error) {
      if (error instanceof WorkerDeckError) throw new CliError(error.message, error.code);
      throw error;
    }
  } finally {
    store.close();
  }
}

// Operator Deck key store on the dispatcher database: one standing Deck
// key per deck UUID. The key is read from stdin only (never argv) and is
// never printed; error messages carry neither the deck nor the key.
function runDeckKeyCommand(rest, flags) {
  const [sub] = rest;
  const oneDeck = (verb) => {
    const decks = flags.deck ?? [];
    if (decks.length !== 1 || !DECK_UUID_PATTERN.test(decks[0])) {
      throw new CliError(`deck-key ${verb} requires --deck <deck UUID>`);
    }
    // Deck UUIDs are stored lowercase; normalize here too so printed
    // output matches the stored spelling whatever case was typed.
    return decks[0].toLowerCase();
  };
  const store = createDeckKeyStore({ path: flags.db ?? dispatcherDbPath(stateDir()) });
  try {
    switch (sub) {
      case "set": {
        const deckId = oneDeck("set");
        // Surrounding whitespace (the trailing newline of a pipe) is cut;
        // anything left must be one non-empty token, which the store
        // enforces without ever echoing it.
        const key = readFileSync(0, "utf8").trim();
        let stored;
        try {
          stored = store.set({ deckId, key });
        } catch (error) {
          if (error?.code === "validation") throw new CliError(error.message);
          throw error;
        }
        print(stored);
        return 0;
      }
      case "list":
        print({ deckKeys: store.list() });
        return 0;
      case "remove": {
        const deckId = oneDeck("remove");
        print({ deckId, removed: store.remove({ deckId }) });
        return 0;
      }
      default:
        throw new CliError("deck-key requires one of: set, list, remove");
    }
  } finally {
    store.close();
  }
}

// Operator repository credentials on the dispatcher database: one
// token per pattern (exact `owner/repo` or wildcard `owner/*`),
// stored separately from job data. The token is read from stdin only
// (never argv) and is never printed; the matching credential rides
// the claiming node's claim only.
function runRepositoryCredentialCommand(rest, flags) {
  const [sub] = rest;
  const onePattern = (verb) => {
    if (typeof flags.pattern !== "string" || flags.pattern.length === 0) {
      throw new CliError(`repository-credential ${verb} requires --pattern <owner/repo|owner/*>`);
    }
    try {
      return normalizeRepositoryPattern(flags.pattern);
    } catch (error) {
      throw new CliError(error.message);
    }
  };
  const store = createRepositoryCredentialStore({ path: flags.db ?? dispatcherDbPath(stateDir()) });
  try {
    switch (sub) {
      case "set": {
        const pattern = onePattern("set");
        const token = readFileSync(0, "utf8").trim();
        let stored;
        try {
          stored = store.set({ pattern, token });
        } catch (error) {
          if (error?.code === "validation") throw new CliError(error.message);
          throw error;
        }
        print(stored);
        return 0;
      }
      case "list":
        print({ repositoryCredentials: store.list() });
        return 0;
      case "remove": {
        const pattern = onePattern("remove");
        print({ pattern, removed: store.remove({ pattern }) });
        return 0;
      }
      default:
        throw new CliError("repository-credential requires one of: set, list, remove");
    }
  } finally {
    store.close();
  }
}

function goldenJobV2() {
  const g = GOLDEN_VECTORS.deckEditJob;
  return {
    contractVersion: "2.0.0",
    id: g.id,
    clientId: "claude",
    mode: g.mode,
    deckId: g.deckId.replace(/^deck-/, ""),
    workspace: { path: g.workspace.path },
    prompt: g.prompt,
    wakeTarget: g.wakeTarget,
    ...(g.resumeSessionId ? { resumeSessionId: g.resumeSessionId } : {}),
  };
}

function loadJob(spec) {
  if (spec === undefined) return goldenJobV2();
  const text = spec === "-" ? readFileSync(0, "utf8") : readFileSync(spec, "utf8");
  return JSON.parse(text);
}

// `--input-file <path>=<local file>` bindings must match the job's
// declared inputFiles exactly: an extra binding, or a declared entry
// with no binding, fails `invalid_job` before any request is sent.
function inputFileBindings(job, flags) {
  const bindings = new Map();
  for (const spec of flags.inputFile ?? []) {
    const separator = String(spec).indexOf("=");
    if (separator <= 0 || separator === String(spec).length - 1) {
      throw new CliError(`invalid_job: --input-file must be <path>=<local file>, got ${JSON.stringify(spec)}`, "invalid_job");
    }
    const path = String(spec).slice(0, separator);
    const localFile = String(spec).slice(separator + 1);
    if (bindings.has(path)) {
      throw new CliError(`invalid_job: duplicate --input-file for inputFiles path ${path}`, "invalid_job");
    }
    bindings.set(path, localFile);
  }
  const declared = Array.isArray(job?.inputFiles)
    ? job.inputFiles.map((entry) => entry?.path).filter((path) => typeof path === "string")
    : [];
  for (const path of bindings.keys()) {
    if (!declared.includes(path)) {
      throw new CliError(`invalid_job: --input-file ${path} is not in the job's inputFiles`, "invalid_job");
    }
  }
  for (const path of declared) {
    if (!bindings.has(path)) {
      throw new CliError(`invalid_job: inputFiles entry ${path} has no --input-file`, "invalid_job");
    }
  }
  return bindings;
}

// `submit --dry-run`: run the job through the submit door (validation,
// the grant check and the deck check), then — when a local dispatcher
// database is present — the dispatcher's standing Deck key presence
// check for the job's deck (`deck_key_missing` when that store holds
// none), print the verdict including the
// eligibility verdict per enrolled node, and store nothing. Without a
// local dispatcher database the CLI cannot see a remote dispatcher's
// key store, so it does not invent a `deck_key_missing` verdict: it
// accepts with a note that key presence is checked at the dispatcher at
// real submit. The grant
// is resolved from the same local configuration a real submit uses — a
// configured leader grant (AGENT_RUNNER_LEADERS), the golden fixture
// grant under --fixture, or the local grant registry (the dispatcher's
// database, when it exists locally and AGENT_RUNNER_GRANT_ID +
// AGENT_RUNNER_GRANT_REFERENCE authenticate against it — the
// opaque-credential path). When no grant can be resolved locally the
// door validates the job alone and the dispatcher applies the binding
// at real submit. Eligibility verdicts come from the local dispatcher
// database when one is present (--db or the default state dir), else
// from the fleet snapshot of the fixture/HTTP transport.
function registryGrantForDryRun(ownerId, flags, reference) {
  if (!ownerId?.startsWith(LEADER_OWNER_PREFIX) || !reference) return undefined;
  const grantId = process.env.AGENT_RUNNER_GRANT_ID
    ?? leaderGrantId(ownerId.slice(LEADER_OWNER_PREFIX.length));
  const dbPath = flags.db ?? dispatcherDbPath(stateDir());
  if (!existsSync(dbPath)) return undefined;
  const store = createGrantStore({ path: dbPath });
  try {
    return structuredClone(store.authenticate({ ownerId, grantId, reference }));
  } catch {
    return undefined;
  } finally {
    store.close();
  }
}

async function runSubmitDryRun(flags) {
  const job = loadJob(flags.job);
  inputFileBindings(job, flags);
  const envReference = process.env.AGENT_RUNNER_GRANT_REFERENCE;
  let ownerId = flags.owner ?? process.env.AGENT_RUNNER_OWNER_ID ?? undefined;
  let grant;
  if (ownerId !== undefined && ownerId.startsWith(LEADER_OWNER_PREFIX)) {
    const name = ownerId.slice(LEADER_OWNER_PREFIX.length);
    const configured = configuredLeaders().find((leader) => leader.name === name);
    if (configured) {
      grant = structuredClone(createLeaderGrant(name, {
        reference: envReference ?? "grant-ref-dry-run",
        deckIds: configured.deckIds,
      }));
    } else {
      grant = registryGrantForDryRun(ownerId, flags, envReference);
      if (!grant) throw new CliError("owner authentication failed", "owner_unauthorized");
    }
  } else if (flags.fixture || process.env.AGENT_RUNNER_TRANSPORT === "fixture") {
    grant = structuredClone(
      job?.mode === "readonly" ? GOLDEN_VECTORS.deckReadonlyGrant : GOLDEN_VECTORS.deckEditGrant,
    );
    if (envReference) grant.reference = envReference;
    ownerId ??= grant.subject.id;
  }
  if (!ownerId) throw new CliError("owner authentication required: set AGENT_RUNNER_OWNER_ID or --owner", "owner_unauthorized");
  const verdict = prepareJobSubmission(job, {
    ownerId,
    grant,
    wakeTarget: flags["wake-target"],
    now: () => FIXTURE_NOW,
  });
  if (!verdict.ok) throw new CliError(verdict.message, verdict.code);
  let eligibilityVerdict = null;
  let deckKeyNote = null;
  const localDbPath = flags.db ?? dispatcherDbPath(stateDir());
  if (existsSync(localDbPath)) {
    const dispatcher = createJobDispatcher({ path: localDbPath });
    try {
      const res = await dispatcher.dryRunSubmit({
        principal: { ownerId }, job, grant, wakeTarget: flags["wake-target"],
      });
      if (!res.accept) throw new CliError(res.message, res.code);
      eligibilityVerdict = res.eligibility ?? null;
    } finally {
      dispatcher.close();
    }
  } else {
    // No local dispatcher database: the CLI cannot see a remote
    // dispatcher's standing Deck key store (or the fixture transport's),
    // so it must not invent a `deck_key_missing` verdict here — a remote
    // dispatcher holding the key would accept the real submit that this
    // dry-run would wrongly refuse. Accept with a note that key presence
    // is checked at the dispatcher at submit, and take the eligibility
    // verdict from the fixture/HTTP transport's fleet snapshot.
    deckKeyNote = "standing Deck key presence is checked at the dispatcher at submit; no local dispatcher database is present to check it here";
    try {
      const client = submitClient({ flags });
      try {
        const fleet = await client.fleet();
        const aggregate = eligibilityAcrossNodes(
          verdict.job,
          (fleet.nodes ?? []).filter((n) => n.state !== "removed"),
        );
        eligibilityVerdict = {
          ok: aggregate.state === "eligible",
          state: aggregate.state,
          reason: aggregate.reason,
          verdicts: aggregate.verdicts,
        };
      } finally {
        client.close();
      }
    } catch {
      eligibilityVerdict = { ok: false, state: "waiting", reason: "waiting: no enrolled nodes", verdicts: [] };
    }
  }
  print({
    accept: true,
    dryRun: true,
    jobId: verdict.job.id,
    contractVersion: job.contractVersion ?? "1.0.0",
    ownerId,
    grantId: verdict.job.grantId ?? null,
    ...(deckKeyNote ? { note: deckKeyNote } : {}),
    eligibility: eligibilityVerdict,
  });
  return 0;
}

function print(value) {
  process.stdout.write(`${JSON.stringify(value)}\n`);
}

function requireJobId(positionals, command) {
  const [jobId] = positionals;
  if (!jobId) throw new CliError(`${command} requires a run id argument`);
  return jobId;
}

// Fixture CLI for `node run-one`: consumes the Deck skill server binding
// from the launch plan (MCP config env) and writes a local result file into
// the launch workspace, then emits one session/message/result stream.
function fixtureFakeCli(plan) {
  const skillEnv = plan.mcpConfig?.mcpServers?.["agent-deck"]?.env ?? {};
  const result = {
    ok: true,
    actor: plan.env.LEXICON_ACTOR ?? null,
    deckId: plan.env.AGENT_DECK_ID ?? null,
    grantRef: plan.env.AGENT_RUN_GRANT_REF ?? null,
    skillGrantRef: skillEnv.AGENT_RUN_GRANT_REF ?? null,
    workspaceRoot: plan.workspaceRoot,
  };
  writeFileSync(join(plan.cwd, "result.json"), `${JSON.stringify(result, null, 2)}\n`);
  const session = "session-node-cli-1";
  return {
    exitCode: 0,
    lines: [
      `{"type":"system","subtype":"init","session_id":"${session}"}\n`
      + `{"type":"assistant","message":{"content":[{"type":"text","text":"fixture CLI done"}]},"session_id":"${session}"}\n`
      + `{"type":"result","subtype":"success","result":"Done.","session_id":"${session}"}\n`,
    ],
  };
}

// Production runner for the unit launcher: the streaming spawn runner
// (argv spawned directly, never a shell string; stdout/stderr delivered
// incrementally through the callbacks the launcher forwards, while the
// returned promise still settles with the exit code for cleanup
// ordering). A missing/failing binary resolves as a nonzero code with
// its error text, so preflight fails closed. `--systemd-runner <path>`
// is the injectable test seam: that executable is substituted for
// systemctl/systemd-run, so deterministic tests can drive the exact
// production wiring against a double instead of the host's systemd.
function createSystemdRunner(overrideCommand = null) {
  const spawnRunner = createSpawnRunner();
  return (argv, callbacks) => {
    const command = overrideCommand && (argv[0] === "systemd-run" || argv[0] === "systemctl")
      ? overrideCommand
      : argv[0];
    return spawnRunner([command, ...argv.slice(1)], callbacks);
  };
}

async function runNodeDoctor(flags) {
  // Fetch the dispatcher's served profile when an endpoint is
  // configured. A failed fetch (throw or no profile received) is
  // reported nonconforming — doctor must not exit zero against the
  // standalone default when the served profile was never received.
  // With no endpoint configured, the standalone default is checked,
  // exactly like a node daemon with no fetcher. The check itself is
  // the node's shared one (src/node-profile.js), run under this
  // process's identity — the same env a job launched from here
  // would see.
  let profile = null;
  let fetchFailed = false;
  const endpoint = flags.dispatcher ?? process.env.AGENT_RUNNER_DISPATCHER ?? null;
  if (endpoint) {
    try {
      const dispatcher = createHttpNodeDispatcher({
        endpoint,
        fetchFn: (url, opts = {}) => fetch(url, { ...opts, signal: AbortSignal.timeout(5_000) }),
      });
      profile = await dispatcher.getNodeProfile({});
      if (profile === null || profile === undefined) fetchFailed = true;
    } catch {
      fetchFailed = true;
    }
  }
  const report = runNodeProfileCheck(profile ?? DEFAULT_NODE_PROFILE, {
    nodeId: flags.name ?? flags.node ?? "node",
    env: process.env,
    ...(fetchFailed ? { profileFetchFailed: true } : {}),
  });
  if (flags.json) {
    print(report);
  } else {
    for (const line of formatNodeProfileLines(report)) {
      process.stdout.write(`${line}\n`);
    }
    process.stdout.write(`conforms: ${report.conforms}\n`);
  }
  return report.conforms ? 0 : 1;
}

async function runNodeCommand(rest, flags) {
  const [sub] = rest;
  if (sub === "doctor") return runNodeDoctor(flags);
  if (sub !== "run-one") throw new CliError("node command requires the run-one subcommand");
  const runtime = flags.runtime ?? "claude";
  const workspace = resolve(flags.workspace ?? process.cwd());

  if (!flags.fixture) {
    // Production VPS mode: consume one queued claim for an already-enrolled
    // node from the --db dispatcher file, with the real launch adapter, a
    // LinuxBudget + transient-unit launcher, and the heartbeat loop. No
    // enrolment, no fixture job insertion — the claim must already exist.
    if (!flags.db) {
      throw new CliError(
        "node run-one requires --db <dispatcher file> (or --fixture for the in-memory smoke fixture)",
      );
    }
    const nodeId = flags.node ?? (process.platform === "darwin" ? "node-mac-1" : "node-vps-1");
    const credential = flags.credential ?? process.env.AGENT_RUNNER_NODE_CREDENTIAL;
    if (!credential) {
      throw new CliError(
        "node run-one requires --credential or AGENT_RUNNER_NODE_CREDENTIAL for the already-enrolled node",
      );
    }
    const dispatcher = createJobDispatcher({ path: flags.db });
    try {
      const isDarwin = process.platform === "darwin";
      const budget = isDarwin
        ? createDarwinBudget({ pressureSampler: createMemoryPressureSampler() })
        : createLinuxBudget();
      const launcher = isDarwin
        ? createDarwinLauncher({ budget })
        : createLinuxUnitLauncher({ budget, runner: createSystemdRunner(flags["systemd-runner"] ?? null) });
      const loginFingerprintFor = createLoginFingerprintReader({ env: process.env, cacheMs: 5_000 });
      // No fingerprint read in this one-shot discovery snapshot (it
      // would double the status probes); the worker's reader below
      // still binds any cap it observes to the current login.
      const probedCapabilities = discoverLocalCapabilities({ env: process.env });
      // Fleet headroom (NOT-1728): same fresh-sample gate as the node
      // daemon — heartbeat samples, pre-claim and pre-launch checks.
      const headroomConfig = resolveHeadroomConfig({ env: process.env });
      const headroomSampler = createOsHeadroomSampler({ limits: headroomConfig.limits });
      const admissionGate = createLocalAdmissionGate();
      const pull = createPullNode({
        dispatcher,
        nodeId,
        credential,
        headroomSampler,
        headroomLimits: headroomConfig.limits,
        headroomFreshAfterMs: headroomConfig.freshAfterMs,
        snapshot: () => {
          const runningJobIds = budget.runningJobIds();
          const headroom = headroomSampler({ runningJobIds });
          return {
            runningJobIds,
            runnerVersion: VERSION,
            runtimeCapabilities: probedCapabilities,
            ...(headroom ? { headroom } : {}),
          };
        },
      });
      const adapter = createLaunchAdapter(runtime, { parentEnv: process.env });
      // The node's one Deck endpoint (the Deck key comes only from the
      // claim), same wiring as the node daemon (src/service.js).
      const deckEndpoint = resolveNodeDeckEndpoint(process.env);
      const ignoredNotice = ignoredDeckTokenFileNotice(process.env);
      if (ignoredNotice) process.stderr.write(`${ignoredNotice}\n`);
      const worker = createLocalWorker({
        pullNode: pull,
        adapter,
        dispatcher,
        budget,
        launcher,
        headroomSampler,
        headroomLimits: headroomConfig.limits,
        headroomFreshAfterMs: headroomConfig.freshAfterMs,
        admissionGate,
        workspaces: [workspace],
        loginFingerprintFor,
        log: (line) => process.stderr.write(`${line}\n`),
        ...nodeDeckOptions(runtime, deckEndpoint),
        grantRef: (job) => job.grantRef ?? process.env.AGENT_RUNNER_GRANT_REFERENCE ?? undefined,
      });
      let pressureTimer = null;
      if (isDarwin) {
        await budget.refreshPressure();
        pressureTimer = setInterval(() => { void budget.refreshPressure(); }, budget.config.pressureIntervalMs);
        pressureTimer.unref?.();
      }
      worker.start();
      try {
        const outcome = await worker.runNext();
        print(outcome ?? { status: null, reason: "no claimable work" });
        return outcome?.status === "completed" ? 0 : 1;
      } finally {
        if (pressureTimer !== null) clearInterval(pressureTimer);
        worker.stop();
      }
    } finally {
      dispatcher.close();
    }
  }

  // --fixture smoke mode: in-memory dispatcher, golden job, fake CLI. This
  // exercises the same worker wiring without any production claim.
  const nodeId = "node-vps-1";
  const dispatcher = createJobDispatcher({ path: ":memory:", now: () => FIXTURE_NOW });
  try {
    const token = await dispatcher.createEnrolmentToken({ nodeId });
    const pull = createPullNode({
      dispatcher,
      nodeId,
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"],
        labels: { host: "vps" },
        os: "linux/x64",
        runnerVersion: VERSION,
        runtimeCapabilities: discoverLocalCapabilities({
          env: {
            ...process.env,
            ANTHROPIC_API_KEY: "fixture-anthropic-key",
            OPENAI_API_KEY: "fixture-openai-key",
            CURSOR_API_KEY: "fixture-cursor-key",
          },
          // Fixture smoke mode launches the fake CLI, so no real client
          // binary is required for the v2 job (clientId claude) to be
          // schedulable on a host without one (e.g. CI).
          binaryAvailable: () => true,
        }),
      },
    });
    await pull.enrol();
    const job = goldenJobV2();
    job.id = "job-node-cli-1";
    job.workspace = { path: workspace };
    if (runtime === "muse") delete job.resumeSessionId;
    // Fixture smoke mode only: stand in for box setup having stored the
    // golden deck's standing key in this throwaway in-memory dispatcher
    // (the golden grant references here are already public test doubles).
    // Production dispatchers get keys only via `deck-key set`.
    dispatcher.setDeckKey({ deckId: job.deckId, key: "adg_fixture-smoke-key" });
    await dispatcher.submit({
      principal: { ownerId: GOLDEN_VECTORS.deckEditGrant.subject.id },
      job,
      grant: structuredClone(GOLDEN_VECTORS.deckEditGrant),
    });
    const adapter = createLaunchAdapter(runtime, { spawnFn: fixtureFakeCli, parentEnv: process.env });
    const worker = createLocalWorker({
      pullNode: pull,
      adapter,
      dispatcher,
      budget: createLinuxBudget(),
      workspaces: [workspace],
      deck: { url: "https://deck.example.test" },
      skillServers: [{ name: "agent-deck", command: "deck-mcp" }],
      grantReferences: { [GOLDEN_VECTORS.deckEditGrant.id]: GOLDEN_VECTORS.deckEditGrant.reference },
    });
    const outcome = await worker.runNext();
    print(outcome ?? { status: null, reason: "no claimable work" });
    return outcome?.status === "completed" ? 0 : 1;
  } finally {
    dispatcher.close();
  }
}

async function runDispatcherCommand(rest, flags) {
  const [sub, nodeId] = rest;
  const verbs = ["enrol", "claim", "heartbeat", "drain", "undrain", "status"];
  if (!verbs.includes(sub)) throw new CliError(`dispatcher requires one of: ${verbs.join(", ")}`);
  if (!nodeId) throw new CliError(`dispatcher ${sub} requires a node id argument`);
  if (!flags.db) throw new CliError("dispatcher commands require --db <path>");
  const credential = flags.credential ?? process.env.AGENT_RUNNER_NODE_CREDENTIAL;
  const dispatcher = createJobDispatcher({ path: flags.db });
  try {
    switch (sub) {
      case "enrol": {
        const token = await dispatcher.createEnrolmentToken({ nodeId });
        const enrolled = await dispatcher.enrolNodeWithToken({
          enrolmentToken: token.enrolmentToken,
          nodeId,
          capabilities: ["read", "write"],
          labels: { host: "vps" },
          runnerVersion: VERSION,
          runtimeCapabilities: discoverLocalCapabilities({ env: process.env }),
        });
        print({ nodeId, credential: enrolled.credential, state: enrolled.state });
        return 0;
      }
      case "claim":
        print(await dispatcher.claimNext({ nodeId, credential }) ?? { claim: null, nodeId });
        return 0;
      case "heartbeat":
        print(await dispatcher.heartbeatNode({ nodeId, credential }));
        return 0;
      case "drain":
        print(await dispatcher.drainNode({ nodeId, credential }));
        return 0;
      case "undrain":
        print(await dispatcher.undrainNode({ nodeId, credential }));
        return 0;
      case "status":
        print(await dispatcher.getNode({ nodeId }));
        return 0;
      default:
        return 1;
    }
  } finally {
    dispatcher.close();
  }
}

// Operator drain/undrain/retire on the dispatcher host, authorized by the
// local admin token (AGENT_RUNNER_ADMIN_TOKEN, else <state
// dir>/admin-token) — never the node's credential, which lives only on
// the node. The admin token is sent as a bearer header and never printed.
async function runAdminCommand(rest, flags) {
  const [sub, nodeId] = rest;
  if (sub !== "drain" && sub !== "undrain" && sub !== "retire") throw new CliError("admin requires one of: drain, undrain, retire");
  if (!nodeId) throw new CliError(`admin ${sub} requires a node id argument`);
  const adminTokenPath = join(stateDir(), "admin-token");
  let adminToken = process.env.AGENT_RUNNER_ADMIN_TOKEN || undefined;
  if (!adminToken) {
    try {
      adminToken = readFileSync(adminTokenPath, "utf8").trim() || undefined;
    } catch {
      adminToken = undefined;
    }
  }
  if (!adminToken) {
    throw new CliError(
      `no admin token available: set AGENT_RUNNER_ADMIN_TOKEN or start the dispatcher so it writes ${adminTokenPath}`,
      "unauthorized",
    );
  }
  const endpoint = flags.dispatcher
    ?? process.env.AGENT_RUNNER_DISPATCHER
    ?? process.env.RUNNER_DISPATCHER_ENDPOINT
    ?? DEFAULT_DISPATCHER_ENDPOINT;
  const dispatcher = createHttpNodeDispatcher({ endpoint, adminToken });
  const record = sub === "drain"
    ? await dispatcher.adminDrainNode({ nodeId })
    : sub === "undrain"
      ? await dispatcher.adminUndrainNode({ nodeId })
      : await dispatcher.adminRetireNode({ nodeId, force: flags.force === true });
  print(record);
  return 0;
}

async function main() {
  const { positionals, flags } = parseArgs(process.argv.slice(2));
  const [command, ...rest] = positionals;

  switch (command) {
    case "--version":
    case "-v":
    case "version":
      console.log(VERSION);
      return 0;
    case "protocol":
      console.log(PROTOCOL_ID);
      return 0;
    case "--help":
    case "-h":
    case "help":
    case undefined:
      console.log(USAGE);
      return 0;
  }

  if (command === "node" && rest.length === 0 && flags.name !== undefined) return runNodeDaemon(flags);
  if (command === "node") return runNodeCommand(rest, flags);
  if (command === "dispatcher" && rest.length === 0 && flags.bind !== undefined) return runDispatcherDaemon(flags);
  if (command === "dispatcher") return runDispatcherCommand(rest, flags);
  if (command === "grant") return runGrantCommand(rest, flags);
  if (command === "worker-decks") return runWorkerDecksCommand(rest, flags);
  if (command === "deck-key") return runDeckKeyCommand(rest, flags);
  if (command === "repository-credential") return runRepositoryCredentialCommand(rest, flags);
  if (command === "admin") return runAdminCommand(rest, flags);
  if (command === "submit" && flags.dryRun) {
    try {
      return await runSubmitDryRun(flags);
    } catch (error) {
      if (error instanceof CliError) throw error;
      if (error instanceof SyntaxError) throw new CliError(`job file is not valid JSON: ${error.message}`);
      throw error;
    }
  }

  const known = ["submit", "status", "list", "wait", "cancel", "resume", "transfer", "retarget", "capacity", "drain", "fleet", "mcp"];
  if (!known.includes(command)) {
    console.error(`unknown argument: ${command}\n\n${USAGE}`);
    return 1;
  }

  if (command === "fleet" && flags.db && !flags.events) {
    const dispatcher = createJobDispatcher({ path: flags.db });
    try {
      print(await dispatcher.fleetSnapshot({}));
    } finally {
      dispatcher.close();
    }
    return 0;
  }

  // Validate --input-file bindings before any client is built or any
  // request sent: a missing/extra binding fails `invalid_job` locally.
  let preloadedJob = null;
  let inputBindings = new Map();
  if (command === "submit") {
    preloadedJob = loadJob(flags.job);
    inputBindings = inputFileBindings(preloadedJob, flags);
  }

  const client = submitClient({ flags });
  try {
    switch (command) {
      case "submit": {
        const job = preloadedJob ?? loadJob(flags.job);
        // Stage each --input-file's local bytes with the dispatcher, under
        // the submitter's owner auth, before submitting the job that names
        // them. A local file that does not match its declared identity
        // fails before staging it (the dispatcher would discard it as an
        // integrity mismatch on the final piece either way).
        if (Array.isArray(job?.inputFiles)) {
          for (const entry of job.inputFiles) {
            const localFile = inputBindings.get(entry?.path);
            if (localFile === undefined) break;
            const bytes = readFileSync(localFile);
            const actualSha = createHash("sha256").update(bytes).digest("hex");
            if (bytes.length !== entry.sizeBytes || actualSha !== entry.sha256) {
              throw new CliError(
                `input_file_integrity_mismatch: --input-file ${entry.path}=${localFile} does not match the sha256/sizeBytes declared in inputFiles`,
                "input_file_integrity_mismatch",
              );
            }
            // eslint-disable-next-line no-await-in-loop
            await client.stageInputFileBytes(bytes, { sha256: entry.sha256, sizeBytes: entry.sizeBytes });
          }
        }
        print(await client.submit(job, { wakeTarget: flags["wake-target"] }));
        return 0;
      }
      case "status": {
        const jobId = requireJobId(rest, command);
        if (flags.cursor === undefined) {
          print(await client.status(jobId));
        } else {
          // Resume first: it may advance the job, so the snapshot must be
          // the post-resume one (or a status fetched after resume), never
          // a status captured before it.
          const resumed = await client.resume(jobId, { cursor: flags.cursor });
          const base = resumed.status ?? (await client.status(jobId));
          print({ ...base, events: resumed.events, cursor: resumed.cursor });
        }
        return 0;
      }
      case "list":
        print({ jobs: await client.list() });
        return 0;
      case "wait": {
        const jobId = requireJobId(rest, command);
        const terminal = await client.wait(jobId, {
          cursor: flags.cursor,
          onEvent: (event) => print(event),
        });
        print({
          terminal: true,
          jobId: terminal.jobId,
          runId: terminal.runId,
          status: terminal.status,
          reason: terminal.reason,
          ...(terminal.failure ? { failure: terminal.failure } : {}),
          seq: terminal.seq,
          cursor: terminal.cursor,
        });
        return terminal.status === "completed" ? 0 : 1;
      }
      case "cancel": {
        const jobId = requireJobId(rest, command);
        print(await client.cancel(jobId));
        return 0;
      }
      case "resume": {
        const jobId = requireJobId(rest, command);
        const resumed = await client.resume(jobId, {
          cursor: flags.cursor,
          wakeTarget: flags["wake-target"],
        });
        for (const event of resumed.events) print(event);
        print({
          jobId,
          runId: jobId,
          cursor: resumed.cursor,
          status: resumed.status ?? null,
        });
        return 0;
      }
      case "transfer": {
        const jobId = requireJobId(rest, command);
        if (!flags.to) throw new CliError("transfer requires --to <ownerId>");
        print(await client.transfer(jobId, {
          newOwnerId: flags.to,
          expectedOwnerId: flags["expected-owner"],
          wakeTarget: flags["wake-target"],
        }));
        return 0;
      }
      case "retarget": {
        const jobId = requireJobId(rest, command);
        if (!flags["wake-target"]) throw new CliError("retarget requires --wake-target <ref>");
        print(await client.retargetCallback(jobId, { wakeTarget: flags["wake-target"] }));
        return 0;
      }
      case "capacity":
        print(await client.capacity());
        return 0;
      case "drain":
        print(await client.drain({ nodeId: flags.node }));
        return 0;
      case "fleet":
        if (flags.events) {
          print(await client.fleetEvents({ cursor: flags.cursor }));
        } else {
          // fleet --json: the snapshot (JSON is this CLI's normal output
          // for every command; --json is accepted explicitly here).
          print(await client.fleet());
        }
        return 0;
      case "mcp":
        await serveMcpStdio({ client });
        return 0;
      default:
        console.error(`unknown argument: ${command}\n\n${USAGE}`);
        return 1;
    }
  } finally {
    if (command !== "mcp") client.close();
  }
}

main().then(
  (code) => {
    process.exitCode = code;
  },
  (error) => {
    const code = error?.code ?? (error instanceof TypeError ? "invalid_argument" : "error");
    const message = error instanceof Error ? error.message : String(error);
    process.stderr.write(`${JSON.stringify({ error: { code, message } })}\n`);
    process.exitCode = 1;
  },
);
