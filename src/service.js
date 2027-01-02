// Long-running production roles: the dispatcher daemon
// (`agent-runner dispatcher --bind <host:port>`) and the pull-node daemon
// (`agent-runner node --name <node>`).
//
// State lives in one private directory (`stateDir`, default
// $AGENT_RUNNER_STATE_DIR, else $XDG_STATE_HOME/agent-runner, else
// ~/.local/state/agent-runner, mode 0700):
//   dispatcher.db           jobs, events, nodes, callbacks and leader grants
//   admin-token             local operator secret (0600), minted by the
//                           dispatcher; a same-user node uses it to obtain
//                           its single-use enrolment token
//   nodes/<name>.credential the node's identity-bound credential (0600)
//
// Portable outbox return: when the dispatcher is started with a briefs
// root (`briefsRoot` option or AGENT_RUNNER_BRIEFS_ROOT; outbox root
// `outboxRoot`/AGENT_RUNNER_OUTBOX_ROOT, default `<stateDir>/outbox`),
// jobs declaring `outboxReturn` (`{ destination?, resultFileName? }`
// on the job) return their exact result file + transcript through
// `RemoteOutboxClient` over the authenticated node transport and are
// staged + published on the VPS (`<briefsRoot>/<leaderSegment>/<jobId>/`,
// leader segment derived from the job owner: `leader:<name>` -> `<name>`).
// See README "Portable outbox return through the production service".

import {
  chmodSync, closeSync, constants, existsSync, fstatSync, lstatSync,
  mkdirSync, openSync, readFileSync, readSync, readlinkSync, realpathSync,
  renameSync, writeFileSync,
} from "node:fs";
import { homedir, hostname } from "node:os";
import { basename, dirname, join, resolve, sep } from "node:path";
import { randomBytes } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { createWorkspacePreparer, WorkspaceError } from "./workspace.js";
import { claimRepositoryCredential, repositoryOwner } from "./repository-credentials.js";

export { claimRepositoryCredential } from "./repository-credentials.js";

import { DEFAULT_RETENTION_DAYS, createJobDispatcher } from "./jobs.js";
import { createGrantStore } from "./grants.js";
import { DEFAULT_DISPATCHER_ENDPOINT, createHttpNodeDispatcher, createRunnerHttpServer } from "./http.js";
import { HEARTBEAT_INTERVAL_MS, createPullNode } from "./leases.js";
import { createLocalWorker } from "./node.js";
import { USAGE_LIMIT_DEFAULT_BACKOFF_MS } from "./failure.js";
import { USAGE_CAP_RECHECK_INTERVAL_MS, createLiveUsageProbe, createUsageCapTracker } from "./usage-caps.js";
import { BROWSER_EDIT_TOOLS, BROWSER_MCP_SERVER_NAME, BROWSER_TOOL_CAPABILITY, LAUNCH_RUNTIMES, activeCappedUntil, capabilityStringsForView, clientCapApplies, createLaunchAdapter, isValidBrowserTools, localDeckMcpServer, missingCapabilities, readWorkerMcpServers, requiredCapabilitiesForLaunch, sanitizeRuntimeCapabilities } from "./adapters.js";
import { runNodeCheck } from "./check-worker-client.js";
import { OUTBOX_ARTIFACT_CHUNK_BYTES, OUTBOX_ARTIFACT_MAX_BYTES, PROTOCOL_VERSION } from "./protocol.js";
import { DECK_TOKEN_TEMPLATE, claimDeckKey, createLocalDeckPreflightClient, ignoredDeckTokenFileNotice, normalizeDeckMcpUrl, resolveNodeDeckEndpoint } from "./private-features.js";
import { createLocalAdmissionGate, createOsHeadroomSampler, resolveHeadroomConfig } from "./headroom.js";
import {
  NODE_PROFILE_CHECK_INTERVAL_MS,
  createNodeProfileChecker,
  formatNodeProfileLines,
} from "./node-profile.js";
import { createFencedOutbox, sha256Hex, stagedArtifactRef } from "./private-features.js";

/**
 * The node's Deck MCP endpoint URL from `AGENT_RUNNER_DECK_MCP_URL` (the
 * legacy `AGENT_RUNNER_CLAUDE_MCP_URL` still works as an alias). Null when
 * unset: no Deck MCP server is launched and no stdio `agent-deck` command
 * is inherited — a client without a configured endpoint simply has no
 * Deck server instead of silently binding to the node's default deck.
 */
export function resolveLocalDeckMcpUrl(env = process.env) {
  const url = env?.AGENT_RUNNER_DECK_MCP_URL || env?.AGENT_RUNNER_CLAUDE_MCP_URL;
  return typeof url === "string" && url.length > 0 ? url : null;
}

/**
 * Finished-job retention in days for the dispatcher daemon (NOT-1995):
 * the `retentionDays` option when present, else
 * `AGENT_RUNNER_RETENTION_DAYS`, else the default of 8. `0` turns
 * deletion off. An invalid value fails startup naming the setting —
 * never silently falls back to a different retention.
 */
export function resolveRetentionDays({ env = process.env, retentionDays } = {}) {
  if (retentionDays !== undefined && retentionDays !== null) {
    if (!Number.isFinite(retentionDays) || retentionDays < 0) {
      const error = new Error("retentionDays must be a finite number >= 0 (0 disables finished-job deletion)");
      error.code = "validation";
      throw error;
    }
    return retentionDays;
  }
  const raw = env?.AGENT_RUNNER_RETENTION_DAYS;
  if (raw === undefined || raw === "") return DEFAULT_RETENTION_DAYS;
  const days = Number(raw);
  if (!Number.isFinite(days) || days < 0) {
    const error = new Error("AGENT_RUNNER_RETENTION_DAYS must be a non-negative number of days (0 disables finished-job deletion)");
    error.code = "validation";
    throw error;
  }
  return days;
}

// Every runtime launches against the node's one Deck endpoint (loopback,
// or remote over Tailscale) with the job's deck and workspace as scope
// headers. The node's Deck key comes only from the claim: when a claim
// carries a key, the entry also carries
// `Authorization: Bearer ${AGENT_DECK_RUN_TOKEN}`, an env template the
// runtime expands from its child env; the secret never enters argv or
// MCP config. A claim with no key gives a bearer-free entry. Before
// launch the node preflights that bind (initialize with the same
// headers, session closed) so an unbindable deck fails the job instead
// of stranding the worker at its Deck gate.
export function nodeSkillServers(runtime, env, endpoint = resolveNodeDeckEndpoint(env)) {
  if (!endpoint) return [];
  return [({ deckId, workspaceRoot, job, claim }) => {
    const server = localDeckMcpServer(endpoint.url, { deckId: deckId ?? job?.deckId, workspaceRoot });
    const token = claimDeckKey(claim);
    if (!token) return server;
    return { ...server, headers: { Authorization: DECK_TOKEN_TEMPLATE, ...(server.headers ?? {}) } };
  }];
}

/**
 * LocalWorker Deck options for the node's endpoint (shared by the node
 * daemon and `agent-runner node --once`): the Deck binding, the launch
 * entry, and the pre-launch bind check. Empty when no endpoint is
 * configured. Per job, the Deck key carried on the claim is the only
 * key — in both the entry and the bind check (LocalWorker likewise
 * takes the child-env token from the claim); the clear-text rule is
 * enforced for a claim key before any request is sent.
 */
export function nodeDeckOptions(runtime, endpoint) {
  if (!endpoint) return {};
  return {
    deck: { url: endpoint.url },
    skillServers: nodeSkillServers(runtime, null, endpoint),
    deckPreflightFor: (ctx) => {
      const token = claimDeckKey(ctx.claim);
      // A claim key never crosses plain http to a host that is neither
      // loopback nor tailnet: normalize throws here, before any
      // request, and the job fails deck_bind_failed.
      if (token) normalizeDeckMcpUrl(endpoint.url);
      return createLocalDeckPreflightClient({
        url: endpoint.url,
        token,
        deckId: ctx.deckId ?? ctx.job?.deckId,
        workspaceRoot: ctx.workspaceRoot,
      });
    },
  };
}

export { resolveNodeDeckEndpoint, ignoredDeckTokenFileNotice } from "./private-features.js";

/**
 * Worker MCP skill servers (NOT-1820): the node-local servers from
 * `RUNNER_WORKER_MCP_SERVERS_FILE` filtered by
 * `RUNNER_WORKER_MCP_ALLOWED_NAMES`, as LocalWorker skill-server
 * factories. The pilot `browser` factory attaches the server only to a
 * job that declares `requires: ["tool:browser"]` in edit mode — a
 * readonly job or one without the requirement gets nothing, so neither
 * the command nor any browser permission reaches its launch. A missing
 * or malformed file yields no factories (the node runs on, unoffered).
 * Only an entry carrying the exact browser contract (six edit tools,
 * empty readonly — `isValidBrowserTools`) attaches, with the canonical
 * six declared, so the launch adapters permission exactly those.
 */
export function workerMcpSkillServersForServers(servers = {}) {
  const factories = [];
  const browser = servers?.[BROWSER_MCP_SERVER_NAME];
  if (browser && isValidBrowserTools(browser.tools)) {
    factories.push(({ job } = {}) => {
      if (job?.mode !== "edit") return null;
      if (!Array.isArray(job?.requires) || !job.requires.includes(BROWSER_TOOL_CAPABILITY)) return null;
      return {
        name: BROWSER_MCP_SERVER_NAME,
        command: browser.command,
        ...(Array.isArray(browser.args) && browser.args.length > 0 ? { args: [...browser.args] } : {}),
        tools: {
          edit: [...BROWSER_EDIT_TOOLS],
          readonly: [],
        },
      };
    });
  }
  return factories;
}

export function nodeWorkerMcpSkillServers(env = process.env, { readFile } = {}) {
  return workerMcpSkillServersForServers(readWorkerMcpServers({ env, ...(readFile ? { readFile } : {}) }));
}

/**
 * Per-grant credential map for the node daemon: grantId -> scoped grant
 * reference, resolved by LocalWorker from the claim record's grant binding.
 * Normal job contracts carry only the grant binding on the claim record,
 * never the credential, and
 * the dispatcher's grant registry stores only a hash of each reference —
 * so distinct per-run bearers for concurrent jobs must be provisioned to
 * the node out of band: the `grantReferences` option, or the
 * `AGENT_RUNNER_GRANT_REFERENCES` env var as a JSON object (sanitized
 * example: `{"grant-leader-alice-edit-1":"<reference>"}`). The option
 * wins per grantId over the env. Without a map entry the legacy
 * node-wide `AGENT_RUNNER_GRANT_REFERENCE` fallback still applies in
 * (see the worker wiring in runNodeService). Invalid input fails
 * node startup with a sanitized error — the raw value is never echoed
 * (it carries credentials).
 */
export function resolveNodeGrantReferences({ env = process.env, grantReferences = null } = {}) {
  const fromEnv = {};
  const raw = env?.AGENT_RUNNER_GRANT_REFERENCES;
  if (typeof raw === "string" && raw.trim().length > 0) {
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch {
      const error = new Error("AGENT_RUNNER_GRANT_REFERENCES must be a JSON object mapping grantId to its scoped grant reference");
      error.code = "validation";
      throw error;
    }
    Object.assign(fromEnv, validateGrantReferenceMap(parsed, "AGENT_RUNNER_GRANT_REFERENCES"));
  }
  const fromOption = grantReferences === null || grantReferences === undefined
    ? {}
    : validateGrantReferenceMap(grantReferences, "grantReferences option");
  return { ...fromEnv, ...fromOption };
}

function validateGrantReferenceMap(value, label) {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    const error = new Error(`${label} must be an object mapping each grantId to a non-empty scoped grant reference`);
    error.code = "validation";
    throw error;
  }
  const out = {};
  for (const [grantId, reference] of Object.entries(value)) {
    if (typeof grantId !== "string" || grantId.length === 0
      || typeof reference !== "string" || reference.length === 0) {
      const error = new Error(`${label} must map every grantId to a non-empty scoped grant reference`);
      error.code = "validation";
      throw error;
    }
    out[grantId] = reference;
  }
  return out;
}

/**
 * The per-run credential carried on an authenticated claim, when the
 * dispatcher attaches one (`grantRef` on the claim record / claim, a
 * `grantReference`, or `grant.reference`), or on the claimed job itself
 * (`job.grantRef`): the scoped credential issued for this claim's job
 * only. Returns null when the claim/job carries none.
 */
export function claimGrantCredential(claim) {
  for (const candidate of [
    claim?.grantRef,
    claim?.claim?.grantRef,
    claim?.grantReference,
    claim?.claim?.grantReference,
    claim?.grant?.reference,
    claim?.claim?.grant?.reference,
    claim?.job?.grantRef,
    claim?.job?.grantReference,
  ]) {
    if (typeof candidate === "string" && candidate.length > 0) return candidate;
  }
  return null;
}

export function defaultStateDir(env = process.env) {
  if (env.AGENT_RUNNER_STATE_DIR) return env.AGENT_RUNNER_STATE_DIR;
  const base = env.XDG_STATE_HOME || join(env.HOME || homedir(), ".local", "state");
  return join(base, "agent-runner");
}

export function dispatcherDbPath(stateDir) {
  return join(stateDir, "dispatcher.db");
}

function ensurePrivateDir(dir) {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  chmodSync(dir, 0o700);
}

/** Write a secret file atomically with mode 0600. */
export function writePrivateFile(path, text) {
  // Create a missing parent privately; never re-mode an existing one.
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const tmp = `${path}.${process.pid}.tmp`;
  writeFileSync(tmp, text, { mode: 0o600 });
  chmodSync(tmp, 0o600);
  renameSync(tmp, path);
}

function readSecret(path) {
  try {
    const text = readFileSync(path, "utf8").trim();
    return text.length > 0 ? text : null;
  } catch {
    return null;
  }
}

/** Read the admin token, minting it (0600) when absent. */
export function ensureAdminToken(stateDir) {
  const path = join(stateDir, "admin-token");
  const existing = readSecret(path);
  if (existing) return existing;
  const token = `rad-${randomBytes(32).toString("base64url")}`;
  writePrivateFile(path, `${token}\n`);
  return token;
}

/**
 * Start the dispatcher daemon. Resolves with `{ address, close() }` once
 * listening. Runs the terminal-callback delivery and stale-node sweeps on
 * timers; `RUNNER_WAKE_HOOK` (when it names a file) is the callback hook.
 */
export async function startDispatcherService({
  bind,
  stateDir = defaultStateDir(),
  dbPath,
  wakeHook = process.env.RUNNER_WAKE_HOOK,
  callbackSpawn,
  sweepIntervalMs = 5_000,
  log = (line) => process.stderr.write(`${line}\n`),
  now,
  outbox = null,
  outboxRoot,
  briefsRoot,
  outboxDestination = "briefs",
  outboxForbiddenRoots = [],
  dispatcherHost,
  headroomLimits,
  headroomProfile,
  headroomFreshAfterMs,
  nodeProfile,
  repositoryCredentialStore,
  repositoryCredentials,
  retentionDays,
} = {}) {
  ensurePrivateDir(stateDir);
  const path = dbPath ?? dispatcherDbPath(stateDir);
  const callbackHook = typeof wakeHook === "string" && wakeHook.length > 0 ? wakeHook : null;
  if (callbackHook && !existsSync(callbackHook)) {
    log(`agent-runner dispatcher: wake hook ${callbackHook} does not exist yet; deliveries retry until it does`);
  }
  // Portable-outbox return (VPS side): when a briefs root is configured
  // (option, or AGENT_RUNNER_BRIEFS_ROOT) — or an outbox instance is
  // supplied directly — the dispatcher stages uploads from remote
  // nodes into its fenced outbox and publishes them through the
  // pre-terminal hook. Outbox root defaults to AGENT_RUNNER_OUTBOX_ROOT
  // or `<stateDir>/outbox`. Without either, portable staging is
  // disabled (`outbox_unavailable`) and ordinary jobs are unaffected.
  const resolvedBriefsRoot = briefsRoot ?? process.env.AGENT_RUNNER_BRIEFS_ROOT ?? null;
  let resolvedOutbox = outbox;
  if (!resolvedOutbox && resolvedBriefsRoot) {
    resolvedOutbox = createFencedOutbox({
      root: outboxRoot ?? process.env.AGENT_RUNNER_OUTBOX_ROOT ?? join(stateDir, "outbox"),
      briefsRoot: resolvedBriefsRoot,
      forbiddenRoots: outboxForbiddenRoots,
      maxBytes: OUTBOX_ARTIFACT_MAX_BYTES,
      ...(typeof now === "function" ? { now } : {}),
    });
  }
  const dispatcherHeadroom = resolveHeadroomConfig({
    env: process.env,
    profile: headroomProfile,
    ...(headroomLimits !== undefined ? { limits: headroomLimits } : {}),
    ...(headroomFreshAfterMs !== undefined ? { freshAfterMs: headroomFreshAfterMs } : {}),
  });
  // Finished-job retention (NOT-1995): `retentionDays` option, else
  // AGENT_RUNNER_RETENTION_DAYS, else 8 days; 0 disables deletion.
  // Resolved (and validated) before the database opens so an invalid
  // setting fails startup instead of silently changing retention.
  const resolvedRetentionDays = resolveRetentionDays({
    env: process.env,
    ...(retentionDays !== undefined ? { retentionDays } : {}),
  });
  const dispatcher = createJobDispatcher({
    path, callbackHook, outbox: resolvedOutbox, outboxDestination, retentionDays: resolvedRetentionDays,
    ...(callbackSpawn !== undefined ? { callbackSpawn } : {}),
    headroomLimits: dispatcherHeadroom.limits,
    headroomFreshAfterMs: dispatcherHeadroom.freshAfterMs,
    ...(nodeProfile !== undefined ? { nodeProfile } : {}),
    ...(dispatcherHost !== undefined ? { dispatcherHost } : {}),
    ...(typeof log === "function" ? { log } : {}),
    ...(typeof now === "function" ? { now } : {}),
    ...(repositoryCredentialStore !== undefined ? { repositoryCredentialStore } : {}),
  });
  // Operator-supplied repository credentials seeded at service start
  // (`repositoryCredentials`: a pattern -> token map, a pattern ->
  // `{ token, canPush? }` map, or `[{ pattern, token, canPush? }]`;
  // the neutral settings agent-box resolves at deploy land here).
  // Seeding writes only through the dispatcher's separate credential
  // store — never job data — and a malformed entry fails startup
  // sanitized, naming no token.
  if (repositoryCredentials !== undefined && repositoryCredentials !== null) {
    const entries = Array.isArray(repositoryCredentials)
      ? repositoryCredentials.map((e) => [e?.pattern ?? e?.repository, e])
      : Object.entries(repositoryCredentials);
    for (const [pattern, value] of entries) {
      const token = typeof value === "string" ? value : value?.token;
      dispatcher.setRepositoryCredential({
        pattern,
        token,
        ...(value && typeof value === "object" && value.canPush === false ? { canPush: false } : {}),
      });
    }
  }
  const grants = createGrantStore({ path });
  const adminToken = ensureAdminToken(stateDir);
  const http = createRunnerHttpServer({ dispatcher, grants, adminToken, log });
  let address;
  try {
    address = await http.listen(bind);
  } catch (error) {
    grants.close();
    dispatcher.close();
    throw error;
  }
  let sweepInFlight = null;
  const sweep = () => {
    if (sweepInFlight) return sweepInFlight;
    sweepInFlight = (async () => {
      try {
        await dispatcher.expireStaleNodes();
        if (callbackHook) await dispatcher.dispatchCallbacks({});
        // Retention (NOT-1995): delete finished jobs past the limit in
        // small batches that yield to the event loop (see
        // JobDispatcher.pruneFinishedJobs). Runs after callback
        // dispatch so a delivery acked in this sweep is judged on the
        // next one; a failure is logged by the catch below, loudly.
        await dispatcher.pruneFinishedJobs();
      } catch (error) {
        log(`agent-runner dispatcher: sweep failed: ${error?.message ?? error}`);
      }
    })().finally(() => { sweepInFlight = null; });
    return sweepInFlight;
  };
  if (callbackHook) {
    try { await dispatcher.recoverHeldCallbacks(); } catch { /* retried by sweeps */ }
  }
  const timer = setInterval(() => { void sweep(); }, sweepIntervalMs);
  const retentionLabel = resolvedRetentionDays === 0 ? "off" : `${resolvedRetentionDays}d`;
  log(`agent-runner dispatcher: listening on ${address.host}:${address.port} (state ${stateDir}, finished-job retention ${retentionLabel})`);
  return {
    address,
    dispatcher,
    grants,
    outbox: resolvedOutbox,
    async close() {
      clearInterval(timer);
      await http.close();
      grants.close();
      // NOT-1844: settle an in-flight sweep / callback delivery before
      // the dispatcher closes its database, so a callback resolving
      // during shutdown persists its acknowledgement instead of
      // touching a closed database. Bounded: a hook still parked at
      // the bound is abandoned by the dispatcher's `#closed` guards
      // (its delivery stays pending for redelivery) and the daemon's
      // own close bound + explicit exit still end the process promptly.
      const pending = [sweepInFlight, dispatcher.callbacksSettled?.()].filter(Boolean);
      if (pending.length > 0) {
        let boundTimer;
        try {
          await Promise.race([
            Promise.allSettled(pending),
            new Promise((resolve) => { boundTimer = setTimeout(resolve, 2_000); }),
          ]);
        } finally {
          clearTimeout(boundTimer);
        }
      }
      dispatcher.close();
    },
  };
}

function sleep(ms, signal) {
  return new Promise((resolve) => {
    const onAbort = () => { clearTimeout(timer); resolve(); };
    const timer = setTimeout(() => { signal?.removeEventListener?.("abort", onAbort); resolve(); }, ms);
    signal?.addEventListener?.("abort", onAbort, { once: true });
  });
}

function defaultLabels() {
  return { host: process.platform === "darwin" ? "mac" : "vps" };
}

/**
 * Obtain the node credential: AGENT_RUNNER_NODE_CREDENTIAL, else the saved
 * credential file, else enrol once with a single-use token issued through
 * the local admin token (same user, same host) and save the credential.
 */
async function nodeCredential({ name, endpoint, stateDir, enrolFields, env, log, signal }) {
  if (env.AGENT_RUNNER_NODE_CREDENTIAL) return env.AGENT_RUNNER_NODE_CREDENTIAL;
  const credentialPath = join(stateDir, "nodes", `${name}.credential`);
  const saved = readSecret(credentialPath);
  if (saved) return saved;
  for (;;) {
    if (signal?.aborted) throw new Error("stopped before enrolment");
    const adminToken = env.AGENT_RUNNER_ADMIN_TOKEN || readSecret(join(stateDir, "admin-token"));
    try {
      let enrolmentToken = env.AGENT_RUNNER_ENROLMENT_TOKEN || null;
      if (!enrolmentToken) {
        if (!adminToken) throw new Error(`no admin token at ${join(stateDir, "admin-token")} (start the dispatcher first)`);
        const proxy = createHttpNodeDispatcher({ endpoint, adminToken });
        enrolmentToken = (await proxy.createEnrolmentToken({ nodeId: name })).enrolmentToken;
      }
      const proxy = createHttpNodeDispatcher({ endpoint });
      const enrolled = await proxy.enrolNodeWithToken({ enrolmentToken, nodeId: name, ...enrolFields });
      writePrivateFile(credentialPath, `${enrolled.credential}\n`);
      log(`agent-runner node ${name}: enrolled with dispatcher ${endpoint}`);
      return enrolled.credential;
    } catch (error) {
      if (error?.code === "already_enrolled") {
        throw new Error(`node ${name} is already enrolled but ${credentialPath} is missing; restore the credential or remove the node before enrolling again`);
      }
      log(`agent-runner node ${name}: enrolment pending: ${error?.message ?? error}`);
      await sleep(5_000, signal);
    }
  }
}

const MAX_SYMLINK_HOPS = 40;
const FD_DELETED_SUFFIX = " (deleted)";

// Canonical form of a path: longest existing prefix resolved with
// realpath (symlinks followed to their real location), missing suffix
// re-appended. Mirrors the containment helpers in outbox.js/node.js.
function canonicalPath(path) {
  let current = resolve(path);
  const suffix = [];
  const visited = new Set();
  for (let hops = 0; hops <= MAX_SYMLINK_HOPS; hops += 1) {
    try {
      const real = realpathSync(current);
      return suffix.length ? join(real, ...suffix.reverse()) : real;
    } catch {
      let linkStat = null;
      try { linkStat = lstatSync(current); } catch { linkStat = null; }
      if (linkStat?.isSymbolicLink()) {
        if (visited.has(current)) return null;
        visited.add(current);
        let target;
        try {
          target = resolve(dirname(current), readlinkSync(current));
        } catch {
          return null;
        }
        current = suffix.length ? join(target, ...[...suffix].reverse()) : target;
        suffix.length = 0;
        continue;
      }
      const parent = dirname(current);
      if (parent === current) return resolve(path);
      suffix.push(basename(current));
      current = parent;
    }
  }
  return null;
}

function isUnderRoot(root, path) {
  return path === root || path.startsWith(root + sep);
}

// Canonical location of an open descriptor via /proc/self/fd (Linux
// only): the kernel reports the opened dentry's true path, so a
// pathname swap after open cannot change where the descriptor's bytes
// live. There is no equivalent on macOS — /dev/fd/<n> there is an
// FD-duplication endpoint, not a directory-path proxy, and no
// /proc/self/fd exists — so this returns null off Linux and the
// component-chain binding in openBeneathCanonical (verified identity per
// component) is the binding check there instead.
function fdCanonicalPath(fd) {
  let target = null;
  try {
    target = readlinkSync(`/proc/self/fd/${fd}`);
  } catch {
    try { target = realpathSync(`/proc/self/fd/${fd}`); } catch { target = null; }
  }
  if (typeof target === "string" && target.startsWith(sep)) {
    return target.endsWith(FD_DELETED_SUFFIX)
      ? target.slice(0, -FD_DELETED_SUFFIX.length)
      : target;
  }
  return null;
}

function pathChangedError(canonical) {
  const error = new Error(`path component changed while opening ${canonical}`);
  error.code = "path_changed";
  return error;
}

// Record the identity of every component of `canonical` (an already
// authorized, fully resolved, symlink-free location) via lstat, at
// authorization time: dev/ino plus ctime/mtime/birthtime and size.
// The beneath-the-root walks below must reproduce exactly this
// identity when they open each component; a swap to a symlink fails
// ELOOP under O_NOFOLLOW, and a swap to a different directory/file
// fails the identity check — dev/ino alone is not enough, since a
// deleted component's inode number can be reused by its replacement
// (observed on tmpfs), and timestamps alone are not enough either,
// since a filesystem with coarse timestamp granularity can give a
// just-recreated component the same ctime/birthtime tick — while
// ctime/birthtime cannot be reset by utimes and a replacement file
// must additionally match the recorded size. Throws
// ELOOP/ENOTDIR-coded errors for a non-directory intermediate or a
// symlink component, and propagates ENOENT. Components above the
// authorized root (`strictFromIndex` = its component count) record
// dev/ino only: an ancestor like /tmp has its timestamps changed by
// unrelated processes creating entries, and nothing below the root
// can be redirected by an ancestor swap that O_NOFOLLOW + the pinned
// walk would not already surface.
function recordComponentChain(canonical, { strictFromIndex = 0 } = {}) {
  const parts = canonical.split(sep).filter(Boolean);
  const chain = [];
  let current = sep;
  for (let i = 0; i < parts.length; i += 1) {
    current = join(current, parts[i]);
    const stat = lstatSync(current);
    if (stat.isSymbolicLink()) {
      const error = new Error(`refusing to follow a symlink: ${current}`);
      error.code = "ELOOP";
      throw error;
    }
    const last = i === parts.length - 1;
    if (last ? !stat.isFile() : !stat.isDirectory()) {
      const error = new Error(`component has the wrong type: ${current}`);
      error.code = last ? "ELOOP" : "ENOTDIR";
      throw error;
    }
    chain.push({
      dev: stat.dev, ino: stat.ino, ctimeMs: stat.ctimeMs, mtimeMs: stat.mtimeMs,
      birthtimeMs: stat.birthtimeMs, size: stat.size, strict: i >= strictFromIndex,
    });
  }
  return chain;
}

// Whether an opened component is still the exact inode recorded at
// authorization time. Birthtime is only compared when the filesystem
// reported one (> 0); filesystems without birthtime support report 0
// on both sides.
function chainMatches(opened, expected) {
  if (opened.dev !== expected.dev || opened.ino !== expected.ino) return false;
  if (!expected.strict) return true;
  return opened.ctimeMs === expected.ctimeMs
    && opened.mtimeMs === expected.mtimeMs
    && opened.size === expected.size
    && (!(expected.birthtimeMs > 0) || opened.birthtimeMs === expected.birthtimeMs);
}

// Open `canonical` beneath pinned directory descriptors, component by
// component, with O_NOFOLLOW on every component: each step opens the
// next name relative to the previously opened directory descriptor —
// the openat(dirfd, name, O_NOFOLLOW) equivalent — never by
// re-resolving the pathname from scratch. A descendant that replaces
// an intermediate directory — or the file itself — with a symlink
// after the caller authorized the path therefore fails ELOOP here
// instead of redirecting the read outside the authorized location,
// and a swap after a component is opened cannot affect the pinned
// descriptor beneath it. The caller owns the returned descriptor.
function openBeneathByFd(canonical) {
  const dirFlags = constants.O_RDONLY
    | (constants.O_NOFOLLOW ?? 0)
    | (constants.O_DIRECTORY ?? 0)
    | (constants.O_NONBLOCK ?? 0);
  const fileFlags = constants.O_RDONLY
    | (constants.O_NOFOLLOW ?? 0)
    | (constants.O_NONBLOCK ?? 0);
  let dirFd = openSync(sep, dirFlags);
  try {
    const parts = canonical.split(sep).filter(Boolean);
    if (parts.length === 0) return dirFd;
    for (let i = 0; i < parts.length; i += 1) {
      const last = i === parts.length - 1;
      // /proc/self/fd/<dirfd>/<name> on Linux resolves relative to the
      // pinned directory descriptor (true openat semantics).
      const nextFd = openSync(`/proc/self/fd/${dirFd}/${parts[i]}`, last ? fileFlags : dirFlags);
      closeSync(dirFd);
      if (last) return nextFd;
      dirFd = nextFd;
    }
    return dirFd;
  } catch (error) {
    try { closeSync(dirFd); } catch { /* already closed on the success path */ }
    throw error;
  }
}

// Open `canonical` component by component relative to a pinned working
// directory — the Darwin-capable beneath-the-root walk. Node exposes no
// openat/fchdir, and on macOS /dev/fd/<dirfd>/<name> is NOT an openat
// spelling (opening a component appended to /dev/fd/<n> fails), so the
// pin is the process working directory instead: the kernel holds a
// reference to the directory inode the cwd names, and a relative open
// resolves inside it regardless of later pathname swaps. Each component
// is opened relative to the current pin with O_NOFOLLOW (a symlink swap
// fails ELOOP) and its fstat identity must match the authorization-time
// chain (a swap to a different directory/file fails path_changed); the
// pin then moves one component deeper with a relative chdir, verified
// by opening "." before any child is opened beneath it (a swap between
// the component open and the chdir lands in the wrong directory and the
// "." check rejects it). The walk is fully synchronous, so no other
// code in this process can observe the transient cwd, and the original
// cwd is restored before returning (including on error); the returned
// descriptor stays valid after the restore. The caller owns it.
function openBeneathByChdir(canonical, chain) {
  const dirFlags = constants.O_RDONLY
    | (constants.O_NOFOLLOW ?? 0)
    | (constants.O_DIRECTORY ?? 0)
    | (constants.O_NONBLOCK ?? 0);
  const fileFlags = constants.O_RDONLY
    | (constants.O_NOFOLLOW ?? 0)
    | (constants.O_NONBLOCK ?? 0);
  const parts = canonical.split(sep).filter(Boolean);
  if (parts.length === 0) return openSync(sep, dirFlags);
  if (!Array.isArray(chain) || chain.length !== parts.length) {
    throw pathChangedError(canonical);
  }
  let originalCwd = null;
  try { originalCwd = process.cwd(); } catch { originalCwd = null; }
  let resultFd = null;
  try {
    process.chdir(sep);
    for (let i = 0; i < parts.length; i += 1) {
      const last = i === parts.length - 1;
      const expected = chain[i];
      let fd = openSync(parts[i], last ? fileFlags : dirFlags);
      try {
        const opened = fstatSync(fd);
        if (!chainMatches(opened, expected)) {
          throw pathChangedError(canonical);
        }
        if (last) {
          if (!opened.isFile()) throw pathChangedError(canonical);
          resultFd = fd;
          fd = null;
        } else {
          if (!opened.isDirectory()) throw pathChangedError(canonical);
          // Move the pin into this (verified) directory, then verify
          // the pin itself before opening anything beneath it.
          process.chdir(parts[i]);
          const dotFd = openSync(".", dirFlags);
          try {
            const dot = fstatSync(dotFd);
            if (!chainMatches(dot, expected) || !dot.isDirectory()) {
              throw pathChangedError(canonical);
            }
          } finally {
            closeSync(dotFd);
          }
        }
      } finally {
        if (fd !== null) closeSync(fd);
      }
    }
  } finally {
    try {
      process.chdir(originalCwd ?? sep);
    } catch {
      try { process.chdir(homedir()); } catch { try { process.chdir(sep); } catch { /* cwd was already gone */ } }
    }
  }
  if (resultFd === null) throw pathChangedError(canonical);
  return resultFd;
}

function procFdAvailable() {
  try {
    return lstatSync("/proc/self/fd").isDirectory();
  } catch {
    return false;
  }
}

// Resolve the beneath-the-root mechanism: "fd" (Linux
// /proc/self/fd openat spelling) where that facility exists, "chdir"
// (pinned-cwd walk) everywhere else — notably macOS, which has neither
// /proc/self/fd nor a usable /dev/fd/<dirfd>/<name> spelling.
function resolveBeneathMechanism(mechanism) {
  if (mechanism === "fd" || mechanism === "chdir") return mechanism;
  return procFdAvailable() ? "fd" : "chdir";
}

function openBeneathCanonical(canonical, { chain = null, mechanism = "auto" } = {}) {
  return resolveBeneathMechanism(mechanism) === "fd"
    ? openBeneathByFd(canonical)
    : openBeneathByChdir(canonical, chain);
}

/**
 * Portable (remote-node) outbox client — the node side of the
 * production outbox return path.
 *
 * A portable worker (e.g. a Mac) has no VPS filesystem, so it cannot
 * stage into the dispatcher's `FencedOutbox` directly. This client
 * presents the same `stage`/`inspect` surface `LocalWorker` expects
 * from a local outbox, but `stage` reads the artifact bytes locally
 * (no-follow, capped — see `#readLocalSource`) and uploads them over
 * the dispatcher's authenticated node transport (`stageOutboxArtifact`
 * on the HTTP node dispatcher, carrying this node's identity-bound
 * credential), where the dispatcher re-checks the claim fence and
 * stages the bytes into its VPS outbox. Publication is never done
 * here: it happens on the VPS through the dispatcher's deferred
 * pre-terminal hook during `complete()`.
 *
 * Activation is per job: `appliesToJob` is true only when the job
 * declares `outboxReturn`, so ordinary jobs keep the legacy
 * completion path. Delivery is retried a bounded number of times
 * (`maxAttempts`, default 3) on transient transport failures only;
 * an identical re-upload is safe because the VPS outbox deduplicates
 * it to the first sequenced entry. Errors surface with their stable
 * code and a redacted message (the node credential and the payload
 * are never echoed).
 *
 * Source binding: `stage` accepts `authorizedRoot` (the canonical
 * workspace root for a result, the per-run scratch dir for a
 * transcript — the roots `LocalWorker` authorized before staging).
 * The source's canonical location must stay inside that root, and
 * the bytes are read through a descriptor opened component by
 * component beneath a pinned root — directory descriptors on Linux,
 * the process working directory on macOS (where /dev/fd/<dirfd>/<name>
 * is not an openat spelling) — with O_NOFOLLOW and a verified identity
 * chain (see `openBeneathCanonical`), then bound to the authorized
 * canonical location and the pre-open inode — so a descendant that
 * swaps an intermediate directory for a symlink after the worker's
 * canonical check cannot redirect the read outside the root.
 */
export class RemoteOutboxClient {
  #dispatcher;
  #nodeId;
  #credential;
  #maxAttempts;
  #retryDelayMs;
  #maxBytes;
  #chunkBytes;
  #sleep;
  #beforeFileOpen;
  #beneathMechanism;
  #staged = new Map();

  constructor({
    dispatcher, nodeId, credential,
    maxAttempts = 3, retryDelayMs = 50,
    // Whole-artifact bound (the dispatcher's outbox enforces the same
    // one) and the raw bytes one staging call carries. An artifact at
    // most one piece long goes in a single call, byte-for-byte the
    // request Runner <= 0.13.1 sent; a longer one goes as consecutive
    // pieces, so its size is never limited by one transport message.
    maxBytes = OUTBOX_ARTIFACT_MAX_BYTES, chunkBytes = OUTBOX_ARTIFACT_CHUNK_BYTES,
    sleepFn = (ms) => new Promise((resolve) => { setTimeout(resolve, ms); }),
    beforeFileOpen = null,
    // Beneath-the-root open mechanism for local source reads: "auto"
    // (default) uses the Linux /proc/self/fd openat spelling where
    // available and the pinned-cwd walk elsewhere (macOS); "fd"/"chdir"
    // force one — a test seam so the macOS mechanism is exercised on
    // any host. Production wiring omits it.
    beneathMechanism = "auto",
  } = {}) {
    if (typeof dispatcher?.stageOutboxArtifact !== "function") {
      throw new TypeError("RemoteOutboxClient requires a dispatcher with stageOutboxArtifact() (see createHttpNodeDispatcher)");
    }
    if (typeof nodeId !== "string" || nodeId.length === 0) {
      throw new TypeError("RemoteOutboxClient requires a nodeId");
    }
    if (typeof credential !== "string" || credential.length === 0) {
      throw new TypeError("RemoteOutboxClient requires the node credential");
    }
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new TypeError("maxAttempts must be a positive integer");
    }
    if (!Number.isFinite(maxBytes) || maxBytes < 1) {
      throw new TypeError("maxBytes must be a positive number");
    }
    if (!Number.isInteger(chunkBytes) || chunkBytes < 1 || chunkBytes > OUTBOX_ARTIFACT_CHUNK_BYTES) {
      throw new TypeError(`chunkBytes must be an integer from 1 to ${OUTBOX_ARTIFACT_CHUNK_BYTES}`);
    }
    if (beforeFileOpen !== null && typeof beforeFileOpen !== "function") {
      throw new TypeError("beforeFileOpen must be a function or null");
    }
    if (beneathMechanism !== "auto" && beneathMechanism !== "fd" && beneathMechanism !== "chdir") {
      throw new TypeError('beneathMechanism must be "auto", "fd", or "chdir"');
    }
    this.#dispatcher = dispatcher;
    this.#nodeId = nodeId;
    this.#credential = credential;
    this.#maxAttempts = maxAttempts;
    this.#retryDelayMs = retryDelayMs;
    this.#maxBytes = maxBytes;
    this.#chunkBytes = chunkBytes;
    this.#sleep = sleepFn;
    this.#beforeFileOpen = beforeFileOpen;
    this.#beneathMechanism = beneathMechanism;
  }

  /** Portable outbox applies only to jobs declaring `outboxReturn`. */
  appliesToJob(job) {
    return job?.outboxReturn !== undefined && job?.outboxReturn !== null;
  }

  #codedError(code, message) {
    const error = new Error(message);
    error.code = code;
    return error;
  }

  #redacted(error, payload = null) {
    const code = typeof error?.code === "string" ? error.code : "service_error";
    let message = String(error?.message ?? code);
    for (const secret of [this.#credential, payload]) {
      if (secret && message.includes(secret)) {
        message = message.split(secret).join("[redacted]");
      }
    }
    return this.#codedError(code, message.slice(0, 500));
  }

  #retryable(error) {
    const RETRYABLE = new Set([
      "service_error", "unavailable", "node_unavailable",
      "ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "EAI_AGAIN", "fetch_failed",
    ]);
    const code = error?.code ?? error?.cause?.code;
    return code === undefined || RETRYABLE.has(code);
  }

  // Read one local artifact source bound to its authorized location:
  // the pre-open lstat only selects the error, then the source's
  // canonical location must stay inside `authorizedRoot` when one is
  // supplied (the root LocalWorker authorized before staging), and the
  // file is opened component by component beneath a pinned root
  // with O_NOFOLLOW on every component (`openBeneathCanonical`: descriptor-
  // relative on Linux, pinned-cwd with a verified identity chain on
  // macOS). The opened descriptor is then bound to that canonical
  // location (via its /proc/self/fd resolved path where available)
  // and to the pre-open inode. A pathname swap
  // at any point — an intermediate directory replaced with a symlink
  // after the caller's canonical check, or after this method's own —
  // fails ELOOP / the location binding instead of redirecting the
  // read to bytes outside the authorized root: O_NOFOLLOW on the
  // final pathname component alone only ever protected that last step.
  #readLocalSource(sourcePath, { authorizedRoot } = {}) {
    if (typeof sourcePath !== "string" || sourcePath.length === 0) {
      throw this.#codedError("validation", "sourcePath must be a non-empty string");
    }
    let stat;
    try {
      stat = lstatSync(sourcePath);
    } catch (error) {
      if (error?.code === "ENOENT") {
        throw this.#codedError("source_missing", `source not found: ${sourcePath}`);
      }
      throw error;
    }
    if (stat.isSymbolicLink()) {
      throw this.#codedError("symlink_rejected", `source is a symlink and is never followed: ${sourcePath}`);
    }
    if (!stat.isFile()) {
      throw this.#codedError("validation", `source is not a regular file: ${sourcePath}`);
    }
    if (stat.nlink > 1) {
      throw this.#codedError("forbidden_destination", `refusing to read a multiply-linked file: ${sourcePath}`);
    }
    if (stat.size > this.#maxBytes) {
      throw this.#codedError("artifact_too_large", `source is ${stat.size} bytes, over the ${this.#maxBytes}-byte remote outbox cap: ${sourcePath}`);
    }
    const expectedCanonical = canonicalPath(sourcePath);
    if (expectedCanonical === null) {
      throw this.#codedError("unsafe_path", `source does not resolve (symlink cycle?): ${sourcePath}`);
    }
    let canonicalRoot = null;
    if (authorizedRoot !== undefined && authorizedRoot !== null) {
      canonicalRoot = canonicalPath(authorizedRoot);
      if (canonicalRoot === null || !isUnderRoot(canonicalRoot, expectedCanonical)) {
        throw this.#codedError(
          "forbidden_destination",
          `source resolves outside the authorized root ${String(authorizedRoot)}: ${sourcePath}`,
        );
      }
    }
    // Bind the open to this exact location: record every component's
    // identity now, at authorization time. The beneath-the-root walk
    // must reproduce this chain (O_NOFOLLOW + identity per component),
    // so a swap after this point — in the seam window below or by a
    // still-running descendant at any later moment — is refused
    // instead of redirecting the read. Only the pinned-cwd (macOS)
    // walk consults the chain; the Linux fd walk pins by descriptor.
    let componentChain = null;
    try {
      componentChain = recordComponentChain(expectedCanonical, {
        strictFromIndex: canonicalRoot
          ? canonicalRoot.split(sep).filter(Boolean).length
          : 0,
      });
    } catch (error) {
      if (error?.code === "ELOOP" || error?.code === "ENOTDIR") {
        throw this.#codedError("symlink_rejected", `refusing to follow a symlink: ${sourcePath}`);
      }
      if (error?.code === "ENOENT") {
        throw this.#codedError("source_missing", `source not found: ${sourcePath}`);
      }
      throw error;
    }
    // Test seam (mirrors FencedOutbox): invoked after authorization,
    // immediately before the beneath-the-root open, so tests can
    // swap a pathname deterministically inside the check-then-open
    // window. Production wiring omits it.
    this.#beforeFileOpen?.(sourcePath);
    let fd;
    try {
      fd = openBeneathCanonical(expectedCanonical, { chain: componentChain, mechanism: this.#beneathMechanism });
    } catch (error) {
      if (error?.code === "ELOOP" || error?.code === "ENOTDIR") {
        // ELOOP: a symlink component under O_NOFOLLOW. ENOTDIR: the
        // same swap seen by an O_DIRECTORY component open (Linux
        // reports a symlinked directory component that way).
        throw this.#codedError("symlink_rejected", `refusing to follow a symlink: ${sourcePath}`);
      }
      if (error?.code === "path_changed") {
        throw this.#codedError(
          "forbidden_destination",
          `path changed while being opened, refusing to read outside the authorized location: ${sourcePath}`,
        );
      }
      if (error?.code === "ENOENT") {
        throw this.#codedError("source_missing", `source not found: ${sourcePath}`);
      }
      throw error;
    }
    try {
      const opened = fstatSync(fd);
      if (!opened.isFile()) throw this.#codedError("validation", `source is not a regular file: ${sourcePath}`);
      if (opened.nlink > 1) {
        throw this.#codedError("forbidden_destination", `refusing to read a multiply-linked file: ${sourcePath}`);
      }
      if (opened.dev !== stat.dev || opened.ino !== stat.ino) {
        throw this.#codedError("validation", `file changed while being read: ${sourcePath}`);
      }
      const fdCanonical = fdCanonicalPath(fd);
      if (fdCanonical !== null && fdCanonical !== expectedCanonical) {
        throw this.#codedError(
          "forbidden_destination",
          `opened file resolves to ${fdCanonical}, not the authorized ${expectedCanonical}: ${sourcePath}`,
        );
      }
      if (opened.size > this.#maxBytes) {
        throw this.#codedError("artifact_too_large", `source is ${opened.size} bytes, over the ${this.#maxBytes}-byte remote outbox cap: ${sourcePath}`);
      }
      const chunks = [];
      const scratch = Buffer.alloc(64 * 1024);
      let total = 0;
      for (;;) {
        const count = readSync(fd, scratch, 0, scratch.length, null);
        if (count === 0) break;
        total += count;
        if (total > this.#maxBytes) {
          throw this.#codedError("artifact_too_large", `source exceeds the ${this.#maxBytes}-byte remote outbox cap: ${sourcePath}`);
        }
        chunks.push(Buffer.from(scratch.subarray(0, count)));
      }
      return Buffer.concat(chunks, total);
    } finally {
      closeSync(fd);
    }
  }

  /**
   * Stage one artifact: read its bytes locally, upload them under the
   * claim fence with a bounded retry on transient transport failures,
   * and return the sequenced entry the VPS outbox recorded (an
   * identical retry returns the first entry, `deduplicated: true`).
   * The lease expiry is not forwarded — the dispatcher derives the
   * authoritative fence (including lease currency) from the job row.
   */
  async stage({ jobId, leaderId, fence, kind, sourcePath, mediaType, destination, resultFileName, authorizedRoot, workspaceRoot } = {}) {
    const bytes = this.#readLocalSource(sourcePath, { authorizedRoot: authorizedRoot ?? workspaceRoot });
    const sha256 = sha256Hex(bytes);
    const base = {
      jobId,
      nodeId: this.#nodeId,
      credential: this.#credential,
      attemptId: fence?.attemptId ?? undefined,
      fencingToken: fence?.fencingToken ?? undefined,
      kind,
      mediaType: mediaType ?? undefined,
      sha256,
      sizeBytes: bytes.length,
      leaderId: leaderId ?? undefined,
      destination: destination ?? undefined,
      resultFileName: resultFileName ?? undefined,
    };
    // One call with bounded retry on transient transport failures.
    const send = async (args) => {
      let lastError = null;
      for (let attempt = 1; attempt <= this.#maxAttempts; attempt += 1) {
        try {
          return await this.#dispatcher.stageOutboxArtifact(args);
        } catch (error) {
          lastError = error;
          if (attempt >= this.#maxAttempts || !this.#retryable(error)) break;
          // eslint-disable-next-line no-await-in-loop
          await this.#sleep(this.#retryDelayMs * 2 ** (attempt - 1));
        }
      }
      throw this.#redacted(lastError ?? new Error("remote staging failed"), args.dataBase64);
    };
    let staged;
    if (bytes.length <= this.#chunkBytes) {
      staged = await send({ ...base, dataBase64: bytes.toString("base64") });
    } else {
      // Consecutive pieces; each is fenced and retried on its own, a
      // repeated piece is a no-op on the dispatcher, and the last one
      // returns the staged entry after the whole-file hash check.
      for (let offset = 0; offset < bytes.length; offset += this.#chunkBytes) {
        const piece = bytes.subarray(offset, Math.min(offset + this.#chunkBytes, bytes.length));
        // eslint-disable-next-line no-await-in-loop
        staged = await send({ ...base, offset, dataBase64: piece.toString("base64") });
      }
      if (!staged || staged.staged === false || typeof staged.seq !== "number") {
        // A dispatcher that does not assemble pieces never returns a
        // staged entry for them: fail rather than report a delivery.
        throw this.#codedError("artifact_too_large", `the dispatcher did not stage ${kind} sent in pieces (${bytes.length} bytes); it accepts at most ${this.#chunkBytes} bytes per artifact`);
      }
    }
    const entry = {
      kind: staged?.kind ?? kind,
      seq: staged?.seq ?? null,
      filename: staged?.filename ?? null,
      mediaType: staged?.mediaType ?? mediaType ?? null,
      sha256: staged?.sha256 ?? sha256,
      sizeBytes: staged?.sizeBytes ?? bytes.length,
      stagedRef: staged?.stagedRef ?? stagedArtifactRef(jobId, kind),
      deduplicated: Boolean(staged?.deduplicated),
    };
    const cached = this.#staged.get(jobId) ?? { leaderId: leaderId ?? null, artifacts: new Map() };
    cached.artifacts.set(entry.kind, entry);
    this.#staged.set(jobId, cached);
    return entry;
  }

  /** Last staged view for a job (publication status is VPS-owned). */
  inspect({ jobId } = {}) {
    const cached = this.#staged.get(jobId);
    if (!cached) return null;
    return {
      jobId,
      leaderId: cached.leaderId,
      status: "staged",
      destination: null,
      publishedAt: null,
      deduplicated: false,
      artifacts: [...cached.artifacts.values()].sort((a, b) => (a.seq ?? 0) - (b.seq ?? 0)),
    };
  }

  /** Publication happens on the VPS (pre-terminal hook); never local. */
  publish() {
    throw this.#codedError(
      "outbox_unavailable",
      "a remote outbox client never publishes locally; publication happens on the dispatcher through its pre-terminal hook",
    );
  }
}

export function createRemoteOutboxClient(options) {
  return new RemoteOutboxClient(options);
}

const execFileAsync = promisify(execFile);

// runner-signin stores the node's fine-grained login in gh. Read it per
// checkout so rotations apply immediately. Never inherit GH_TOKEN,
// GITHUB_TOKEN, debug flags or the run's skill credential.
//
// An authenticated claim may carry the dispatcher's one matched
// operator repository credential (`repositoryCredential` on the
// claim, exact `owner/repo` before `owner/*` — see
// repository-credentials.js). When it does, that credential — held
// only in memory for this run's clone and push — replaces the node
// login entirely: a present-but-missing, classic (non-fine-grained)
// or refused match fails once naming the repository owner, with no
// gh call and no fallback. Only when the claim carries no repository
// credential at all (no match) does the node fall back to its gh
// login, exactly as before.
export function nodeWorkspacePreparer(env, { runGit, ghTokenFor } = {}) {
  const ghEnv = { GH_PROMPT_DISABLED: "1" };
  for (const key of ["PATH", "HOME", "GH_CONFIG_DIR", "XDG_CONFIG_HOME"]) {
    if (env[key]) ghEnv[key] = env[key];
  }
  const readGhToken = ghTokenFor ?? (async ({ signal } = {}) => {
    const { stdout } = await execFileAsync("gh", ["auth", "token", "--hostname", "github.com"], {
      env: ghEnv, signal,
    }).catch(() => ({ stdout: "" }));
    return stdout.trim();
  });
  return createWorkspacePreparer({
    ...(runGit !== undefined ? { runGit } : {}),
    async credentialProvider({ repository, ref, sha, mode, signal, claim }) {
      const canPush = mode === "edit";
      if (canPush && !/^runner\/[^/]+\/[^/]+$/.test(ref)) {
        throw new WorkspaceError("workspace_push_denied", "edit jobs require a runner/<issue>/<session> branch");
      }
      const owner = repositoryOwner(repository) ?? "unknown";
      const carried = claimRepositoryCredential(claim);
      if (carried !== null && carried !== undefined) {
        const token = typeof carried === "string" ? carried : (carried.token ?? carried.accessToken ?? carried.credential);
        const refused = typeof carried === "object"
          && (carried.refused === true || carried.status === "refused" || typeof carried.error === "string" && carried.error.length > 0);
        if (typeof token !== "string" || token.length === 0) {
          throw new WorkspaceError("workspace_auth_failed", `repository credential for owner ${owner} is missing its token; refusing to fall back to the node login`);
        }
        if (refused) {
          throw new WorkspaceError("workspace_auth_failed", `repository credential for owner ${owner} was refused; refusing to fall back to the node login`);
        }
        if (!/^github_pat_[a-zA-Z0-9_]+$/.test(token)) {
          throw new WorkspaceError("workspace_auth_failed", `repository credential for owner ${owner} is a classic or otherwise non-fine-grained token; configure a fine-grained GitHub token for owner ${owner}`);
        }
        const claimCanPush = typeof carried === "object" && carried.canPush === false ? false : canPush;
        return { repository, ref, sha, canPush: claimCanPush, token };
      }
      const token = (await readGhToken({ signal }))?.trim() ?? "";
      if (!/^github_pat_[a-zA-Z0-9_]+$/.test(token)) {
        throw new WorkspaceError("workspace_auth_failed", "configure a fine-grained GitHub token in the Runner node's gh login");
      }
      return { repository, ref, sha, canPush, token };
    },
  });
}

/**
 * Default bounded drain on SIGTERM/SIGINT for the pull node: after the
 * first signal the node claims nothing new but keeps heartbeating (and
 * renewing leases) while in-flight runs finish, for up to this long;
 * then it terminates the remaining runs. Ten minutes fits inside the
 * dispatcher's 180s stale window many times over at the 15s heartbeat
 * cadence, and inside a launchd KeepAlive restart cycle.
 */
export const DEFAULT_NODE_STOP_GRACE_MS = 600_000;

/**
 * Bound on waiting for terminated runs to report after the stop grace
 * (or a second signal) cancels them: their process groups are already
 * being SIGTERM/SIGKILL-terminated by the launch path, so this only
 * covers cleanup and the fenced completion report. The daemon exits
 * explicitly afterwards regardless — a lingering handle or detached
 * child can never keep a stopped node alive (and silent).
 */
export const DEFAULT_NODE_TERMINATE_WAIT_MS = 30_000;

function resolveNodeMsOption({ env = process.env, value, envName, fallback, allowZero }) {
  const raw = value ?? env?.[envName];
  if (raw === undefined || raw === null || raw === "") return fallback;
  const parsed = typeof raw === "number" ? raw : Number(raw);
  if (!Number.isFinite(parsed) || parsed < 0 || (!allowZero && parsed === 0)) {
    throw new TypeError(`${envName} must be a ${allowZero ? "non-negative" : "positive"} finite number of milliseconds`);
  }
  return parsed;
}

/** Node stop grace: option, else AGENT_RUNNER_NODE_STOP_GRACE_MS, else 10 minutes. */
export function resolveNodeStopGraceMs({ env = process.env, stopGraceMs } = {}) {
  return resolveNodeMsOption({
    env, value: stopGraceMs, envName: "AGENT_RUNNER_NODE_STOP_GRACE_MS",
    fallback: DEFAULT_NODE_STOP_GRACE_MS, allowZero: true,
  });
}

/** Node heartbeat cadence: option, else AGENT_RUNNER_NODE_HEARTBEAT_INTERVAL_MS, else 15s. */
export function resolveNodeHeartbeatIntervalMs({ env = process.env, heartbeatIntervalMs } = {}) {
  return resolveNodeMsOption({
    env, value: heartbeatIntervalMs, envName: "AGENT_RUNNER_NODE_HEARTBEAT_INTERVAL_MS",
    fallback: HEARTBEAT_INTERVAL_MS, allowZero: false,
  });
}

/**
 * Run the pull-node daemon until `signal` aborts. Claims queued work
 * outbound and runs jobs concurrently (each through the real
 * launch adapter for the job's client and the platform launcher), and
 * heartbeats every 15s.
 *
 * Shutdown contract: on the first `signal` abort (the daemon's first
 * SIGTERM/SIGINT) the node stops claiming new work but keeps
 * heartbeating and renewing leases while claimed runs are in flight.
 * When the runs finish it stops heartbeats and returns. If they have
 * not finished within the stop grace (`stopGraceMs`, else
 * AGENT_RUNNER_NODE_STOP_GRACE_MS, else 10 minutes) — or `forceSignal`
 * aborts (the daemon's second SIGTERM/SIGINT) — it cancels the
 * in-flight runs (the worker abort path terminates each run's process
 * group: SIGTERM, then SIGKILL after the launcher grace), waits a
 * bounded time for their terminal outcomes to be reported, then stops
 * heartbeats immediately before returning. Heartbeats therefore only
 * stop immediately before the daemon exits: the process is never
 * alive but silent.
 */
export async function runNodeService({
  name,
  endpoint = DEFAULT_DISPATCHER_ENDPOINT,
  stateDir = defaultStateDir(),
  workspaces,
  pollMs = 2_000,
  defaultRuntime = "claude",
  env = process.env,
  signal,
  forceSignal,
  stopGraceMs,
  terminateWaitMs,
  heartbeatIntervalMs,
  budget,
  launcher,
  spawnFn,
  grantReferences,
  runGrantCredentialFor,
  capabilityDiscovery = null,
  capabilityProbeIntervalMs = 300_000,
  capabilityProbeTimeoutMs,
  usageProbe,
  usageRecheckIntervalMs = USAGE_CAP_RECHECK_INTERVAL_MS,
  loginFingerprintFor,
  headroomSampler,
  headroomProfile,
  headroomLimits,
  headroomFreshAfterMs,
  nodeProfile = null,
  nodeProfileIntervalMs = NODE_PROFILE_CHECK_INTERVAL_MS,
  log = (line) => process.stderr.write(`${line}\n`),
} = {}) {
  if (runGrantCredentialFor !== undefined && runGrantCredentialFor !== null
    && typeof runGrantCredentialFor !== "function") {
    throw new TypeError("runGrantCredentialFor must be a function (claim) => per-run credential or null");
  }
  if (typeof name !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(name)) {
    throw new TypeError("node --name must match [A-Za-z0-9][A-Za-z0-9_-]*");
  }
  const resolvedStopGraceMs = resolveNodeStopGraceMs({ env, stopGraceMs });
  const resolvedHeartbeatIntervalMs = resolveNodeHeartbeatIntervalMs({ env, heartbeatIntervalMs });
  const resolvedTerminateWaitMs = terminateWaitMs === undefined
    ? DEFAULT_NODE_TERMINATE_WAIT_MS
    : terminateWaitMs;
  if (!Number.isFinite(resolvedTerminateWaitMs) || resolvedTerminateWaitMs < 0) {
    throw new TypeError("terminateWaitMs must be a non-negative finite number");
  }
  ensurePrivateDir(stateDir);
  // The node's one Deck MCP endpoint (AGENT_RUNNER_DECK_MCP_URL). The
  // node's Deck key comes only from each job's claim; the retired
  // per-node key-file variable, when set, is ignored (its file is
  // never opened) and noted once here at startup. An invalid endpoint
  // shape fails node startup here, sanitized, with no fallback; the
  // plain-http clear-text rule applies per job to a claim key.
  const deckEndpoint = resolveNodeDeckEndpoint(env);
  const ignoredNotice = ignoredDeckTokenFileNotice(env);
  if (ignoredNotice) log(ignoredNotice);
  // Per-grant scoped credentials for default local mode: job contracts
  // carry only grantId, so the daemon resolves each claim's grant
  // reference from this map (option, else AGENT_RUNNER_GRANT_REFERENCES)
  // keyed by that grantId. An invalid map fails startup sanitized, with
  // no fallback.
  const nodeGrantReferences = resolveNodeGrantReferences({ env, grantReferences });
  // Worker MCP servers (NOT-1820): read once at startup from
  // RUNNER_WORKER_MCP_SERVERS_FILE / RUNNER_WORKER_MCP_ALLOWED_NAMES.
  // Missing/malformed files simply offer no browser tool; the node
  // keeps running and eligibility keeps browser jobs off it. The same
  // startup snapshot drives both the advertised capability (discovery
  // below) and the attached server, so the two can never drift apart.
  const startupWorkerMcpServers = readWorkerMcpServers({ env });
  const workerMcpSkillServers = workerMcpSkillServersForServers(startupWorkerMcpServers);
  // A systemd user unit's PATH omits ~/.local/bin, where the runtime CLIs
  // (claude, codex, cursor-agent, muse) are installed for the service
  // user (and, in default local skill mode, agent-deck); put it first so
  // launches resolve them.
  const localBin = join(env.HOME || homedir(), ".local", "bin");
  const pathParts = (env.PATH ?? "").split(":").filter(Boolean);
  if (!pathParts.includes(localBin)) env.PATH = [localBin, ...pathParts].join(":");
  // Node-profile conformance (NOT-1835): fetch the dispatcher's one
  // `node-profile/1` at startup and every five minutes and run the
  // shared check under this node's job identity — the same env jobs
  // launch with (PATH just augmented above, HOME, TMPDIR scratch).
  // The report rides every heartbeat; nonconformance is report-only
  // fleet state (one deduplicated incident), never a claim gate.
  // Fetching needs the node credential, bound after enrolment below;
  // the first refresh runs only after that binding. A fetch that
  // throws or returns no profile (dispatcher not yet bound) reports
  // nonconforming rather than conformance to an unchecked default.
  // Created here — after the PATH augmentation
  // and the worker-MCP snapshot — so the check sees exactly the
  // environment and browser offer the worker runs with.
  let profileDispatcher = null;
  let profileCredential = null;
  const browserProfileServer = startupWorkerMcpServers?.[BROWSER_MCP_SERVER_NAME];
  const profileChecker = createNodeProfileChecker({
    profile: nodeProfile ?? undefined,
    intervalMs: nodeProfileIntervalMs,
    fetchProfile: async () => {
      if (!profileDispatcher || typeof profileDispatcher.getNodeProfile !== "function") return null;
      return profileDispatcher.getNodeProfile({ nodeId: name, credential: profileCredential });
    },
    nodeId: name,
    env,
    optionalCapabilities: {
      browser: {
        offered: Boolean(browserProfileServer && isValidBrowserTools(browserProfileServer.tools)),
        version: null,
      },
    },
  });
  const refreshNodeProfile = async () => {
    const report = await profileChecker.refresh();
    if (report && report.conforms === false) {
      const lines = formatNodeProfileLines(report).filter((line) => line.includes(": no:"));
      log(`agent-runner node ${name}: node profile nonconforming: ${lines.join("; ").slice(0, 500)}`);
    }
    return report;
  };
  const isDarwin = process.platform === "darwin";
  let pressureTimer = null;
  if (!budget) {
    if (isDarwin) {
      const { createDarwinBudget, createDarwinLauncher, createMemoryPressureSampler } = await import("./darwin.js");
      budget = createDarwinBudget({ pressureSampler: createMemoryPressureSampler() });
      launcher = launcher ?? createDarwinLauncher({ budget });
      await budget.refreshPressure();
      pressureTimer = setInterval(() => { void budget.refreshPressure(); }, budget.config.pressureIntervalMs);
      pressureTimer.unref?.();
    } else {
      const { createLinuxBudget, createLinuxUnitLauncher, createSpawnRunner } = await import("./linux-budget.js");
      budget = createLinuxBudget();
      if (launcher === undefined) {
        const spawnRunner = createSpawnRunner();
        const override = env.AGENT_RUNNER_SYSTEMD_RUNNER || null;
        const runner = (argv, callbacks) => spawnRunner(
          [override && (argv[0] === "systemd-run" || argv[0] === "systemctl") ? override : argv[0], ...argv.slice(1)],
          callbacks,
        );
        launcher = createLinuxUnitLauncher({ budget, runner });
      }
    }
  }
  // Fleet headroom (NOT-1728): this node's fresh OS sample, stamped
  // into every heartbeat (15s cadence) and checked locally before
  // claim and again before launch. The OS sampler is the default for
  // real nodes; with an injected `spawnFn` double the host figures do
  // not govern launches (doubles/contained practice, like capability
  // discovery below) unless a sampler is supplied explicitly.
  // `headroomSampler: null` disables local sampling entirely. Limits
  // come from options or AGENT_RUNNER_HEADROOM_* env (validated).
  const resolvedHeadroom = resolveHeadroomConfig({
    env,
    profile: headroomProfile,
    ...(headroomLimits !== undefined ? { limits: headroomLimits } : {}),
    ...(headroomFreshAfterMs !== undefined ? { freshAfterMs: headroomFreshAfterMs } : {}),
  });
  const resolvedHeadroomSampler = headroomSampler !== undefined
    ? headroomSampler
    : spawnFn
      ? null
      : createOsHeadroomSampler({ limits: resolvedHeadroom.limits });
  // Heartbeat reporting is separate from the local launch gate: with
  // an injected `spawnFn` double the host figures must not govern
  // launches (gate stays null above), but the node must still REPORT
  // a fresh sample. A production dispatcher is headroom-configured,
  // so its required-sample admission refuses an unmeasured node
  // outright — reporting nothing would strand every job queued
  // forever behind a healthy double. An explicit
  // `headroomSampler: null` still disables reporting entirely.
  const heartbeatHeadroomSampler = resolvedHeadroomSampler
    ?? (headroomSampler === undefined
      ? createOsHeadroomSampler({ limits: resolvedHeadroom.limits })
      : null);
  const admissionGate = createLocalAdmissionGate();
  const snapshot = () => ({ runningJobIds: budget.runningJobIds() });
  // Live capability discovery: each CLI is asked whether it is signed
  // in (`claude auth status`, `codex login status`, `cursor-agent
  // status`; env keys count without probing, Muse keeps its auth-file
  // check). The node probes at start and every
  // `capabilityProbeIntervalMs` (5 minutes by default); heartbeats
  // carry the cached report plus `runnerVersion`. A launch that fails
  // on sign-in marks that runtime `no` here (see the capability check
  // below) until the login changes. With an injected `spawnFn` the
  // host binaries/auth do not govern launches (doubles/contained
  // practice), so no view is reported unless a `capabilityDiscovery`
  // override is supplied.
  // Per-runtime login fingerprints (NOT-1541), read locally and hashed:
  // a usage cap is bound to the login it was observed on, so switching
  // a client to another account/plan clears that client's cap at once
  // (the tracker and each LocalWorker compare against this reader).
  // The reader never blocks its caller (NOT-2007): it returns the last
  // finished reading and kicks a background refresh when that reading
  // is older than the brief 5s cache — the production reader runs in
  // the check worker, so a slow `auth status` exec can no longer stall
  // a heartbeat that needs a fingerprint while a client is capped or
  // marked failed. `loginFingerprintFor: null` explicitly disables it;
  // with doubles (spawnFn / a capabilityDiscovery override) no reader
  // is invented unless one is supplied.
  const loginSource = loginFingerprintFor !== null && loginFingerprintFor !== undefined
    ? (typeof loginFingerprintFor === "function" ? loginFingerprintFor : null)
    : (spawnFn || typeof capabilityDiscovery === "function" ? null : "worker");
  const loginCache = new Map();
  // Per-runtime refreshes (NOT-2007 repair): each runtime refreshes on
  // its own — kicked only when that runtime's reading is stale, and
  // (for the worker reader) in its own one-runtime check — so a slow
  // earlier runtime's check can never delay a later runtime's fresher
  // login reading being published, as a single serial batch did.
  const loginRefreshInflight = new Map();
  const refreshLogin = (runtime) => {
    if (loginSource === null) return Promise.resolve();
    const existing = loginRefreshInflight.get(runtime);
    if (existing) return existing;
    const task = (async () => {
      try {
        let value = null;
        if (typeof loginSource === "function") {
          value = await loginSource(runtime);
        } else {
          const fingerprints = await runNodeCheck({
            kind: "login",
            env: { ...env },
            runtimes: [runtime],
          });
          value = fingerprints?.[runtime];
        }
        loginCache.set(runtime, {
          value: typeof value === "string" && value.length > 0 ? value : null,
          at: Date.now(),
        });
      } catch {
        // Keep the last finished reading, but stamp the attempt so the
        // next retry waits for the 5s cache to go stale again instead
        // of re-running the check on every read.
        const hit = loginCache.get(runtime);
        loginCache.set(runtime, { value: hit?.value ?? null, at: Date.now() });
      }
    })().finally(() => { loginRefreshInflight.delete(runtime); });
    loginRefreshInflight.set(runtime, task);
    return task;
  };
  // Startup only: refresh every runtime (in parallel) before the
  // first heartbeat exists to stall.
  const refreshLogins = () => Promise.all(LAUNCH_RUNTIMES.map((runtime) => refreshLogin(runtime)));
  const resolvedLoginFor = loginSource === null ? null : (runtime) => {
    const hit = loginCache.get(runtime);
    if (!hit || Date.now() - hit.at >= 5_000) void refreshLogin(runtime);
    return hit?.value ?? null;
  };
  // Capability discovery presence only: the real check runs in the
  // check worker (see refreshCapabilities below); an injected
  // `capabilityDiscovery` double still runs on this thread, refreshed
  // in the background like the real one.
  const rawDiscover = typeof capabilityDiscovery === "function"
    ? capabilityDiscovery
    : spawnFn
      ? null
      : () => null;
  // Launch-time sign-in failures, bound to the login they were
  // observed on: runtime -> login fingerprint (or null when no
  // fingerprint was readable). A real launch failure outranks the
  // status probe — the mark holds (the client stays
  // `no: auth failed at launch`) across later heartbeats while the
  // probe still says `yes` for the SAME login, and clears only when
  // the login changes (a different fingerprint, or one appearing
  // where there was none) or when this node process restarts (the
  // map is in-memory).
  const authFailedRuntimes = new Map();
  const loginFingerprintOf = (runtime, client = null) => {
    if (typeof client?.loginFingerprint === "string" && client.loginFingerprint.length > 0) {
      return client.loginFingerprint;
    }
    if (typeof resolvedLoginFor === "function") {
      try {
        const value = resolvedLoginFor(runtime);
        if (typeof value === "string" && value.length > 0) return value;
      } catch { /* an unreadable login keeps the mark login-agnostic */ }
    }
    return null;
  };
  const markRuntimeAuthFailed = (runtime, client = null) => {
    if (typeof runtime !== "string" || runtime.length === 0) return;
    const hinted = typeof client?.loginFingerprint === "string" && client.loginFingerprint.length > 0
      ? client.loginFingerprint
      : null;
    authFailedRuntimes.set(runtime, hinted ?? loginFingerprintOf(runtime, client));
  };
  // Usage-limit caps learned from launches that ended `usage_limited`.
  // Like the auth suppression above, every heartbeat report carries the
  // cap (state `unknown` + `cappedUntil`) so eligibility/claim skip the
  // client instead of re-dispatching into the exhausted quota. A cap
  // lifts at its reset, or earlier once a live usage reading taken after
  // the cap shows the client usable again (see usage-caps.js): a stale
  // "capped until" record never outlives the provider's own limit.
  // `usageProbe` defaults to the live Codex App Server read when this
  // node runs real CLIs; `null` disables live re-checks.
  const resolvedUsageProbe = usageProbe !== undefined
    ? usageProbe
    : rawDiscover !== null && typeof capabilityDiscovery !== "function"
      ? createLiveUsageProbe({ env, clientVersion: PROTOCOL_VERSION })
      : null;
  const usageCaps = createUsageCapTracker({
    probe: resolvedUsageProbe,
    recheckIntervalMs: usageRecheckIntervalMs,
    log,
    nodeId: name,
    loginFor: resolvedLoginFor,
  });
  // Capability refresh (NOT-2007): the synchronous discovery probes
  // run in the check worker (or, for an injected double, in the
  // background) — never on the heartbeat path. `discoverCapabilities`
  // below only ever returns the last finished report (overlaid with
  // launch-auth failures and usage caps) and kicks a refresh when it
  // is stale; the refresh cadence is unchanged
  // (`capabilityProbeIntervalMs`, five minutes by default). A failed
  // refresh keeps the last finished report and logs once per attempt.
  let cachedReport = null;
  let cachedReportAt = 0;
  let capabilityLastAttemptAt = 0;
  let capabilityRefreshInflight = null;
  const refreshCapabilities = () => {
    if (rawDiscover === null) return Promise.resolve(null);
    if (capabilityRefreshInflight !== null) return capabilityRefreshInflight;
    capabilityLastAttemptAt = Date.now();
    capabilityRefreshInflight = (async () => {
      try {
        const base = typeof capabilityDiscovery === "function"
          ? rawDiscover()
          : await runNodeCheck({
            kind: "capabilities",
            env: { ...env },
            workerMcpServers: startupWorkerMcpServers,
            ...(capabilityProbeTimeoutMs !== undefined ? { probeTimeoutMs: capabilityProbeTimeoutMs } : {}),
          });
        cachedReport = base;
        cachedReportAt = Date.now();
        // Do NOT clear launch-auth suppression here: a refreshed
        // report lifts it only when the login changed since the
        // failure (applyAuthFailures below). A timed-out (`unknown`),
        // failing, or same-login passing refresh keeps the runtime
        // `no` — a real launch outweighs the status probe.
        return base;
      } catch (error) {
        log(`agent-runner node ${name}: capability check failed: ${error?.message ?? error}`);
        return cachedReport;
      } finally {
        capabilityRefreshInflight = null;
      }
    })();
    return capabilityRefreshInflight;
  };
  const applyAuthFailures = (report) => {
    if (!report || authFailedRuntimes.size === 0) return report;
    const clients = {};
    for (const [runtime, client] of Object.entries(report.clients ?? {})) {
      if (!authFailedRuntimes.has(runtime)) { clients[runtime] = client; continue; }
      const markedLogin = authFailedRuntimes.get(runtime) ?? null;
      const currentLogin = loginFingerprintOf(runtime, client);
      const loginChanged = (markedLogin !== null && currentLogin !== null && markedLogin !== currentLogin)
        || (markedLogin === null && currentLogin !== null);
      if (loginChanged) {
        // A different login (or a login appearing where none was
        // readable) is a fresh sign-in: the launch failure belongs
        // to the old login, so the probe's word stands again.
        authFailedRuntimes.delete(runtime);
        clients[runtime] = client;
        continue;
      }
      clients[runtime] = {
        ...client,
        auth: false,
        available: false,
        providers: runtime === "claude" ? (client.providers ?? []).filter((name) => name === "meta") : [],
        provider: runtime === "claude" && (client.providers ?? []).includes("meta") ? "meta" : null,
        state: "no",
        reason: "no: auth failed at launch",
      };
    }
    return sanitizeRuntimeCapabilities({ ...report, clients });
  };
  const applyUsageLimits = (report) => {
    const capped = usageCaps.apply(report);
    return capped === report ? report : sanitizeRuntimeCapabilities(capped);
  };
  // Synchronous and heartbeat-safe: carries the last finished report
  // (or null before the first one lands) and only kicks the background
  // refresh when the last attempt finished a probe interval ago.
  const discoverCapabilities = rawDiscover === null ? null : () => {
    const t = Date.now();
    if (capabilityRefreshInflight === null
      && t - Math.max(cachedReportAt, capabilityLastAttemptAt) >= capabilityProbeIntervalMs) {
      void refreshCapabilities();
    }
    if (cachedReport === null) return null;
    return applyAuthFailures(applyUsageLimits(cachedReport));
  };
  // Account/client attribution for the headroom sample: one row per
  // runtime this node can serve, with usage-cap evidence (capped +
  // reset) outranking sign-in state (active/unknown).
  const headroomAccounts = () => {
    if (!discoverCapabilities) return [];
    try {
      const report = discoverCapabilities();
      return Object.entries(report?.clients ?? {}).map(([runtime, client]) => {
        const cappedUntil = usageCaps.cappedUntil(runtime) ?? activeCappedUntil(client);
        return {
          clientId: runtime,
          accountId: null,
          status: cappedUntil !== null ? "capped" : client?.state === "yes" ? "active" : "unknown",
          resetAt: cappedUntil,
        };
      });
    } catch {
      return [];
    }
  };
  const sampleHeadroom = (runningJobIds) => {
    if (heartbeatHeadroomSampler === null || heartbeatHeadroomSampler === undefined) return null;
    try {
      return heartbeatHeadroomSampler({ runningJobIds, accounts: headroomAccounts() }) ?? null;
    } catch {
      return null;
    }
  };
  const liveSnapshot = () => {
    const runningJobIds = budget.runningJobIds();
    const headroom = sampleHeadroom(runningJobIds);
    // Staleness is handled by the startup/interval refresh below, not
    // here: heartbeat snapshots stay synchronous and carry the last
    // completed check report.
    const profile = profileChecker.report();
    return {
      ...snapshot(),
      runnerVersion: PROTOCOL_VERSION,
      ...(discoverCapabilities ? { runtimeCapabilities: discoverCapabilities() } : {}),
      ...(headroom ? { headroom } : {}),
      ...(profile ? { nodeProfile: profile } : {}),
    };
  };
  // First finished check results, awaited once at startup before any
  // heartbeat exists to stall (NOT-2007): enrolment and every later
  // heartbeat carry these until the background refresh replaces them.
  if (rawDiscover !== null) await refreshCapabilities();
  if (resolvedLoginFor !== null) await refreshLogins();
  const enrolFields = {
    capabilities: ["read", "write"],
    labels: defaultLabels(),
    os: `${process.platform}/${process.arch}`,
    runnerVersion: PROTOCOL_VERSION,
    ...(discoverCapabilities ? { runtimeCapabilities: discoverCapabilities() } : {}),
    ...(() => {
      const headroom = sampleHeadroom(budget.runningJobIds());
      return headroom ? { headroom } : {};
    })(),
  };
  const credential = await nodeCredential({ name, endpoint, stateDir, enrolFields, env, log, signal });
  const adminToken = env.AGENT_RUNNER_ADMIN_TOKEN || readSecret(join(stateDir, "admin-token"));
  const dispatcher = createHttpNodeDispatcher({ endpoint, adminToken });
  profileDispatcher = dispatcher;
  profileCredential = credential;
  const pull = createPullNode({
    dispatcher, nodeId: name, credential, snapshot: liveSnapshot,
    heartbeatIntervalMs: resolvedHeartbeatIntervalMs,
    log,
    ...(resolvedHeadroomSampler
      ? {
        headroomSampler: resolvedHeadroomSampler,
        headroomLimits: resolvedHeadroom.limits,
        headroomFreshAfterMs: resolvedHeadroom.freshAfterMs,
      }
      : {}),
  });
  // Portable outbox return: jobs declaring `outboxReturn` stage their
  // result + transcript through this remote client over the
  // authenticated node transport to the VPS outbox (this host may
  // have no VPS filesystem at all). Jobs without the declaration
  // never touch it and keep the legacy completion path.
  const remoteOutbox = createRemoteOutboxClient({ dispatcher, nodeId: name, credential });
  const roots = workspaces ?? (env.RUNNER_NODE_WORKSPACES
    ? env.RUNNER_NODE_WORKSPACES.split(":").filter(Boolean)
    : [env.HOME || homedir()]);
  const workerFor = (runtime, claim) => {
    // Runner grant reference for this claim (AGENT_RUN_GRANT_REF): carried
    // on the authenticated claim/job, or supplied by the node's
    // `runGrantCredentialFor(claim)` provider, else the per-grant map.
    // This is Runner's execution credential, never a Deck credential:
    // Deck access comes only from the node's endpoint and the key on the claim.
    let claimCredential = claimGrantCredential(claim);
    if (!claimCredential && typeof runGrantCredentialFor === "function") {
      try {
        const provided = runGrantCredentialFor(claim);
        if (typeof provided === "string" && provided.length > 0) claimCredential = provided;
      } catch { claimCredential = null; }
    }
    const perClaimGrantReferences = { ...nodeGrantReferences };
    const claimedGrantId = claim?.grantId ?? claim?.claim?.grantId;
    if (claimCredential && typeof claimedGrantId === "string" && claimedGrantId.length > 0) {
      perClaimGrantReferences[claimedGrantId] = claimCredential;
    }
    return createLocalWorker({
    pullNode: pull,
    adapter: createLaunchAdapter(runtime, { parentEnv: env, ...(spawnFn ? { spawnFn } : {}) }),
    dispatcher,
    budget,
    launcher,
    workspaces: roots,
    workspacePreparer: nodeWorkspacePreparer(env),
    // The node's one Deck endpoint serves every runtime (the Deck key
    // comes only from the claim), and the Deck bind is preflighted
    // with this job's scope headers before any CLI starts. Worker MCP
    // servers (browser) attach through the same skillServers path,
    // only to requesting edit jobs.
    ...(() => {
      const deckOptions = nodeDeckOptions(runtime, deckEndpoint);
      return {
        ...deckOptions,
        skillServers: [...(deckOptions.skillServers ?? []), ...workerMcpSkillServers],
      };
    })(),
    outbox: remoteOutbox,
    // Shared sampler + admission gate across every per-claim worker:
    // concurrent admissions serialize check+reserve on this node.
    ...(resolvedHeadroomSampler
      ? {
        headroomSampler: resolvedHeadroomSampler,
        headroomLimits: resolvedHeadroom.limits,
        headroomFreshAfterMs: resolvedHeadroom.freshAfterMs,
        admissionGate,
      }
      : {}),
    // Setup capability re-check through the shared discovery resolver
    // (only when this node reports a live view; see above).
    ...(discoverCapabilities
      ? {
        capabilityCheck: (spec) => {
          const view = discoverCapabilities();
          let missing = missingCapabilities(
            capabilityStringsForView(view),
            requiredCapabilitiesForLaunch(spec.runtime, spec.model ?? null),
          );
          // `unknown` is schedulable: a timed-out probe does not fail a
          // launch either (the launch itself will surface a real
          // sign-in failure, which then marks the runtime `no`). A
          // usage-limit-capped client is the exception: it is `unknown`
          // too, but launching into the exhausted quota is pointless,
          // so its missing capabilities stand (and it is never marked
          // an auth failure for it).
          const client = view?.clients?.[spec.runtime];
          const emberLaunch = spec.runtime === "claude" && typeof spec.model === "string" && /^muse-ember-/.test(spec.model);
          const capped = !emberLaunch && activeCappedUntil(client) !== null && clientCapApplies(client);
          if (client?.state === "unknown" && !capped) {
            missing = missing.filter((cap) => cap !== `runtime:${spec.runtime}` && !cap.startsWith("provider:"));
          }
          // A missing auth provider at launch is a sign-in failure:
          // mark this runtime `no` on the node, bound to the login
          // it was observed on (see applyAuthFailures).
          const ownProvider = { claude: "anthropic", codex: "openai", cursor: "cursor", muse: "meta" }[spec.runtime];
          if (!capped && !emberLaunch && ownProvider && missing.includes(`provider:${ownProvider}`)) {
            markRuntimeAuthFailed(spec.runtime, client);
          }
          return { ok: missing.length === 0, missing, capabilities: view };
        },
      }
      : {}),
    // A launch that fails on sign-in at the CLI marks that runtime
    // `no` on this node until the login changes (see
    // applyAuthFailures).
    onRuntimeAuthFailed: (runtime) => {
      markRuntimeAuthFailed(runtime);
    },
    // A launch that ends on the provider's usage limit caps that
    // runtime on this node's report until the reset (see
    // applyUsageLimits above), bound to the login/node observed.
    onRuntimeUsageLimited: (runtime, resetAt, reason, info) => {
      if (typeof runtime === "string" && runtime.length > 0) {
        usageCaps.set(
          runtime,
          Number.isFinite(resetAt) && resetAt > 0 ? resetAt : Date.now() + USAGE_LIMIT_DEFAULT_BACKOFF_MS,
          {
            login: typeof info?.login === "string" ? info.login : undefined,
            nodeId: typeof info?.nodeId === "string" ? info.nodeId : name,
            ...(Number.isFinite(info?.setAt) ? { setAt: info.setAt } : {}),
          },
        );
      }
    },
    // Login-bound local caps (NOT-1541): the worker clears its own cap
    // when the client's fingerprint changes, logging via this node log.
    ...(resolvedLoginFor ? { loginFingerprintFor: resolvedLoginFor, log } : {}),
    // Per-grant map, then the legacy node-wide fallback.
    grantReferences: perClaimGrantReferences,
    grantRef: (job) => job.grantRef ?? env.AGENT_RUNNER_GRANT_REFERENCE ?? undefined,
    });
  };

  const running = new Map();
  const drainWaiters = new Set();
  const notifyDrain = () => {
    for (const waiter of [...drainWaiters]) waiter();
  };
  // Resolves true when every in-flight run settled first, false on
  // timeout (finite timeoutMs) or when `force` aborts.
  const waitForRunningSettled = (timeoutMs, force) => {
    if (running.size === 0) return Promise.resolve(true);
    return new Promise((resolve) => {
      let settled = false;
      let timer = null;
      const finish = (value) => {
        if (settled) return;
        settled = true;
        if (timer !== null) clearTimeout(timer);
        drainWaiters.delete(check);
        force?.removeEventListener?.("abort", onForce);
        resolve(value);
      };
      const check = () => {
        if (running.size === 0) finish(true);
      };
      const onForce = () => finish(false);
      drainWaiters.add(check);
      if (Number.isFinite(timeoutMs)) {
        timer = setTimeout(() => finish(false), timeoutMs);
      }
      if (force?.aborted) finish(false);
      else force?.addEventListener?.("abort", onForce, { once: true });
      check();
    });
  };
  let wake = () => {};
  const idle = () => new Promise((resolve) => {
    const timer = setTimeout(resolve, pollMs);
    wake = () => { clearTimeout(timer); resolve(); };
  });
  signal?.addEventListener?.("abort", () => wake(), { once: true });

  // Startup profile check (NOT-1835), then every five minutes by
  // default. A check failure is logged and reported, never fatal:
  // the node keeps heartbeating and claiming (report-only).
  try { await refreshNodeProfile(); } catch (error) {
    log(`agent-runner node ${name}: node profile check failed: ${error?.message ?? error}`);
  }
  const profileTimer = setInterval(() => {
    void refreshNodeProfile().catch((error) => {
      log(`agent-runner node ${name}: node profile check failed: ${error?.message ?? error}`);
    });
  }, nodeProfileIntervalMs);
  profileTimer.unref?.();

  for (;;) {
    if (signal?.aborted) break;
    try {
      // heartbeatNow already logs the one detailed heartbeat-failed
      // line for this attempt (the node logger is passed to the pull
      // node above); logging again here would duplicate it.
      await pull.heartbeatNow();
      break;
    } catch {
      await sleep(5_000, signal);
    }
  }
  pull.start();
  log(`agent-runner node ${name}: pulling from ${endpoint} (host ${hostname()})`);
  try {
    while (!signal?.aborted) {
      let claim = null;
      try {
        claim = await pull.claimNext();
      } catch (error) {
        if (error?.code !== "node_unavailable") log(`agent-runner node ${name}: claim failed: ${error?.message ?? error}`);
      }
      if (!claim) {
        await idle();
        continue;
      }
      const requested = claim.job?.clientId;
      const runtime = LAUNCH_RUNTIMES.includes(requested) ? requested : defaultRuntime;
      log(`agent-runner node ${name}: claimed ${claim.jobId} (${runtime})`);
      const worker = workerFor(runtime, claim);
      const task = worker.runClaimed(claim)
        .then((outcome) => log(`agent-runner node ${name}: ${claim.jobId} ${outcome?.status ?? "done"}${outcome?.reason ? ` (${outcome.reason})` : ""}`))
        .catch((error) => log(`agent-runner node ${name}: ${claim.jobId} failed: ${error?.message ?? error}`))
        .finally(() => {
          // A rejected worker must not renew forever. Any retained unit
          // still reports through the budget snapshot until released.
          pull.forgetRunning(claim.jobId);
          running.delete(claim.jobId); wake(); notifyDrain();
        });
      running.set(claim.jobId, { jobId: claim.jobId, worker, task });
    }
    // Shutdown drain: the claim loop stopped on `signal`, but heartbeats
    // (and with them lease renewal) keep running while claimed runs are
    // in flight — pull.stop() is withheld until the very end, so the
    // node is never alive but silent. Runs that finish within the grace
    // report their outcome normally; on grace expiry or a second signal
    // (`forceSignal`) the remaining runs are cancelled through the
    // worker abort path (process-group SIGTERM, then SIGKILL after the
    // launcher's grace) and given a bounded wait to report.
    if (running.size > 0) {
      log(`agent-runner node ${name}: stop signal received; not claiming new work, draining ${running.size} run(s) for up to ${resolvedStopGraceMs}ms (a second signal terminates them immediately)`);
      const finishedInGrace = await waitForRunningSettled(resolvedStopGraceMs, forceSignal);
      if (!finishedInGrace && running.size > 0) {
        const stuck = [...running.values()];
        log(`agent-runner node ${name}: stop grace elapsed; terminating ${stuck.length} run(s)`);
        for (const entry of stuck) {
          try {
            entry.worker.cancel(entry.jobId);
          } catch { /* the bounded wait below still closes shutdown */ }
        }
        const reported = await waitForRunningSettled(resolvedTerminateWaitMs, null);
        if (!reported && running.size > 0) {
          log(`agent-runner node ${name}: ${running.size} run(s) still in flight after the terminate wait; exiting anyway`);
        }
      }
    }
  } finally {
    clearInterval(profileTimer);
    pull.stop();
    if (pressureTimer !== null) clearInterval(pressureTimer);
  }
  return { name, running: [...running.keys()] };
}
