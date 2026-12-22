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

import { chmodSync, existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { homedir, hostname } from "node:os";
import { dirname, join } from "node:path";
import { randomBytes } from "node:crypto";

import { createJobDispatcher } from "./jobs.js";
import { createGrantStore } from "./grants.js";
import { DEFAULT_DISPATCHER_ENDPOINT, createHttpNodeDispatcher, createRunnerHttpServer } from "./http.js";
import { createPullNode } from "./leases.js";
import { createLocalWorker } from "./node.js";
import { LAUNCH_RUNTIMES, createLaunchAdapter } from "./adapters.js";
import { resolveWorkerSkillBinding } from "./worker-skills.js";

export { resolveWorkerSkillBinding } from "./worker-skills.js";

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
  sweepIntervalMs = 5_000,
  log = (line) => process.stderr.write(`${line}\n`),
} = {}) {
  ensurePrivateDir(stateDir);
  const path = dbPath ?? dispatcherDbPath(stateDir);
  const callbackHook = typeof wakeHook === "string" && wakeHook.length > 0 ? wakeHook : null;
  if (callbackHook && !existsSync(callbackHook)) {
    log(`agent-runner dispatcher: wake hook ${callbackHook} does not exist yet; deliveries retry until it does`);
  }
  const dispatcher = createJobDispatcher({ path, callbackHook });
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
  let sweeping = false;
  const sweep = async () => {
    if (sweeping) return;
    sweeping = true;
    try {
      await dispatcher.expireStaleNodes();
      if (callbackHook) await dispatcher.dispatchCallbacks({});
    } catch (error) {
      log(`agent-runner dispatcher: sweep failed: ${error?.message ?? error}`);
    } finally {
      sweeping = false;
    }
  };
  if (callbackHook) {
    try { await dispatcher.recoverHeldCallbacks(); } catch { /* retried by sweeps */ }
  }
  const timer = setInterval(() => { void sweep(); }, sweepIntervalMs);
  log(`agent-runner dispatcher: listening on ${address.host}:${address.port} (state ${stateDir})`);
  return {
    address,
    dispatcher,
    grants,
    async close() {
      clearInterval(timer);
      await http.close();
      grants.close();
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

/**
 * Run the pull-node daemon until `signal` aborts. Claims queued work
 * outbound, runs up to `maxJobs` jobs concurrently (each through the real
 * launch adapter for the job's client and the platform launcher), and
 * heartbeats every 15s.
 */
export async function runNodeService({
  name,
  endpoint = DEFAULT_DISPATCHER_ENDPOINT,
  stateDir = defaultStateDir(),
  workspaces,
  maxJobs = 2,
  pollMs = 2_000,
  defaultRuntime = "claude",
  env = process.env,
  signal,
  budget,
  launcher,
  spawnFn,
  log = (line) => process.stderr.write(`${line}\n`),
} = {}) {
  if (typeof name !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(name)) {
    throw new TypeError("node --name must match [A-Za-z0-9][A-Za-z0-9_-]*");
  }
  ensurePrivateDir(stateDir);
  // Opt-in Deck worker HTTP skills (AGENT_DECK_WORKER_MCP_URL, e.g.
  // http://<vps-tailnet-ip>:2211/mcp): remote nodes without a local Deck
  // CLI consume skills over streamable HTTP with a per-run bearer. An
  // invalid endpoint fails node startup here, sanitized, with no
  // fallback; unset keeps the default local stdio configuration.
  const skillBinding = resolveWorkerSkillBinding(env);
  if (skillBinding) {
    log(`agent-runner node ${name}: Deck worker skills over HTTP at ${skillBinding.origin}/mcp (per-run bearer, no local agent-deck CLI)`);
  }
  // A systemd user unit's PATH omits ~/.local/bin, where the runtime CLIs
  // (claude, codex, cursor-agent, muse) are installed for the service
  // user (and, in default local skill mode, agent-deck); put it first so
  // launches resolve them. HTTP worker-skill mode needs no local Deck CLI.
  const localBin = join(env.HOME || homedir(), ".local", "bin");
  const pathParts = (env.PATH ?? "").split(":").filter(Boolean);
  if (!pathParts.includes(localBin)) env.PATH = [localBin, ...pathParts].join(":");
  const isDarwin = process.platform === "darwin";
  let pressureTimer = null;
  if (!budget) {
    if (isDarwin) {
      const { createDarwinBudget, createDarwinLauncher, createMemoryPressureSampler } = await import("./darwin.js");
      budget = createDarwinBudget({ pressureSampler: createMemoryPressureSampler() });
      launcher = launcher ?? createDarwinLauncher({ budget });
      await budget.refreshPressure();
      pressureTimer = setInterval(() => { void budget.refreshPressure(); }, budget.config.watchdogIntervalMs);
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
  const snapshot = () => ({ capacity: budget.capacitySnapshot(), runningJobIds: budget.runningJobIds() });
  const enrolFields = {
    capabilities: ["read", "write"],
    capacity: budget.capacitySnapshot(),
    labels: defaultLabels(),
    os: `${process.platform}/${process.arch}`,
  };
  const credential = await nodeCredential({ name, endpoint, stateDir, enrolFields, env, log, signal });
  const adminToken = env.AGENT_RUNNER_ADMIN_TOKEN || readSecret(join(stateDir, "admin-token"));
  const dispatcher = createHttpNodeDispatcher({ endpoint, adminToken });
  const pull = createPullNode({ dispatcher, nodeId: name, credential, snapshot });
  const roots = workspaces ?? (env.RUNNER_NODE_WORKSPACES
    ? env.RUNNER_NODE_WORKSPACES.split(":").filter(Boolean)
    : [env.HOME || homedir()]);
  const deckUrl = env.AGENT_DECK_URL;
  const workerFor = (runtime) => createLocalWorker({
    pullNode: pull,
    adapter: createLaunchAdapter(runtime, { parentEnv: env, ...(spawnFn ? { spawnFn } : {}) }),
    dispatcher,
    budget,
    launcher,
    workspaces: roots,
    // HTTP mode (opt-in): streamable HTTP skill server at the configured
    // Deck worker endpoint, per-run bearer resolved per job, preflight
    // verified before spawn — and no local agent-deck invocation at all.
    // Default local mode stays the stdio command named by
    // AGENT_DECK_MCP_COMMAND, exactly as before.
    deck: skillBinding ? { url: skillBinding.origin } : deckUrl ? { url: deckUrl } : undefined,
    deckRunToken: skillBinding
      ? (job, ctx) => ctx?.grantRef ?? skillBinding.tokenFor(job)
      : undefined,
    skillServers: skillBinding
      ? [skillBinding.serverFor]
      : deckUrl ? [{ name: "agent-deck", command: env.AGENT_DECK_MCP_COMMAND ?? "agent-deck" }] : [],
    skillPreflightFor: skillBinding ? (ctx) => skillBinding.clientFor(ctx) : undefined,
    grantRef: (job) => job.grantRef ?? env.AGENT_RUNNER_GRANT_REFERENCE ?? undefined,
  });

  const running = new Map();
  let wake = () => {};
  const idle = () => new Promise((resolve) => {
    const timer = setTimeout(resolve, pollMs);
    wake = () => { clearTimeout(timer); resolve(); };
  });
  signal?.addEventListener?.("abort", () => wake(), { once: true });

  for (;;) {
    if (signal?.aborted) break;
    try {
      await pull.heartbeatNow();
      break;
    } catch (error) {
      log(`agent-runner node ${name}: first heartbeat failed: ${error?.message ?? error}`);
      await sleep(5_000, signal);
    }
  }
  pull.start();
  log(`agent-runner node ${name}: pulling from ${endpoint} (host ${hostname()}, max ${maxJobs} jobs)`);

  try {
    while (!signal?.aborted) {
      if (running.size >= maxJobs) {
        await idle();
        continue;
      }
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
      const task = workerFor(runtime).runClaimed(claim)
        .then((outcome) => log(`agent-runner node ${name}: ${claim.jobId} ${outcome?.status ?? "done"}${outcome?.reason ? ` (${outcome.reason})` : ""}`))
        .catch((error) => log(`agent-runner node ${name}: ${claim.jobId} failed: ${error?.message ?? error}`))
        .finally(() => { running.delete(claim.jobId); wake(); });
      running.set(claim.jobId, task);
    }
  } finally {
    pull.stop();
    if (pressureTimer !== null) clearInterval(pressureTimer);
  }
  return { name, running: [...running.keys()] };
}
