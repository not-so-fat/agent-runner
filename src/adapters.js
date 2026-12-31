// Transport/executor adapter registry, an in-memory test double, and the
// unified Claude / Codex / Cursor / Muse launch adapters.
//
// An adapter is any object providing `send(message)`. The registry only
// stores and looks up adapters; it performs no I/O itself.
//
// Launch adapters sit behind that same registry interface: each runtime
// adapter provides `send(message)` (building a launch plan from the
// message payload and running it through an injectable spawner) plus the
// pure `buildLaunch(spec)` / `parseLine(line)` pair. Building a plan is
// side-effect free and throws LaunchAdapterError before any spawn on an
// unsupported combination, so a bad spec can never reach a child process.

import { sendInput } from "./worker-input.js";
import { spawn, execFile, execFileSync } from "node:child_process";
import { accessSync, constants as fsConstants } from "node:fs";
import { homedir, release as osRelease, tmpdir } from "node:os";
import { existsSync, lstatSync, mkdirSync, readFileSync, readdirSync, realpathSync, rmSync, rmdirSync, unlinkSync, writeFileSync, chmodSync } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { JOB_MODES, RUNTIME_EFFORTS } from "./protocol.js";
import { FAILURE_TAIL_MAX_BYTES, buildFailure, capFailureTail, sanitizeFailureTail, scrubFailureSecrets } from "./failure.js";
import { isLoginFingerprint } from "./usage-caps.js";
import { NODE_PROFILE_FAILURE_REASONS, NODE_PROFILE_VERSION } from "./node-profile.js";

export { NODE_PROFILE_FAILURE_REASONS, NODE_PROFILE_VERSION };

export class AdapterRegistry {
  #adapters = new Map();

  register(name, adapter) {
    if (typeof name !== "string" || name.length === 0) {
      throw new TypeError("adapter name must be a non-empty string");
    }
    if (adapter === null || typeof adapter !== "object" || typeof adapter.send !== "function") {
      throw new TypeError(`adapter ${name} must provide send(message)`);
    }
    this.#adapters.set(name, adapter);
    return this;
  }

  get(name) {
    return this.#adapters.get(name);
  }

  require(name) {
    const adapter = this.#adapters.get(name);
    if (!adapter) throw new Error(`unknown adapter: ${name}`);
    return adapter;
  }

  has(name) {
    return this.#adapters.has(name);
  }

  unregister(name) {
    return this.#adapters.delete(name);
  }

  list() {
    return [...this.#adapters.keys()];
  }

  /** Names alias for list(). */
  names() {
    return this.list();
  }
}

export function createAdapterRegistry() {
  return new AdapterRegistry();
}

/**
 * In-memory adapter double. Records every sent message in `sent`, delivers
 * sent messages to the subscribed listener, and lets tests push inbound
 * messages with `emit(message)`. Performs no I/O.
 */
export function createMemoryAdapter(name = "memory") {
  const sent = [];
  let listener = null;
  return {
    name,
    sent,
    async send(message) {
      sent.push(message);
      listener?.(message);
      return message;
    },
    onMessage(handler) {
      listener = handler;
      return () => {
        if (listener === handler) listener = null;
      };
    },
    emit(message) {
      listener?.(message);
    },
    async close() {
      listener = null;
    },
  };
}

// ---------------------------------------------------------------------------
// Launch adapters: Claude, Codex, Cursor and Muse behind one interface.
//
// A launch spec names the preserved Deck client fields:
//   runtime      "claude" | "codex" | "cursor" | "muse"
//   prompt       non-empty prompt text (delivered via stdin)
//   mode         "readonly" | "edit" (default "readonly")
//   model        optional model id, preserved verbatim per runtime
//   resumeId     optional session/thread/chat id to resume
//   sandbox      "read-only" | "workspace-write" | "danger-full-access";
//                derived from mode when omitted. Readonly requires
//                "read-only"; edit requires "workspace-write" or
//                "danger-full-access" — a contradiction fails before spawn.
//   scratchDir   optional scratch directory; bound as TMPDIR and, where the
//                runtime has an extra-writable-dir flag, as --add-dir
//   pins         { effort?, profile? } pinned per runtime (see matrix below)
//   extraMcpServers  [{ name, command?, args?, url?, headers?, env? }]
//   deck         { url, deckId?, runToken?, mcpServerName? } Deck binding
//   grantRef     opaque scoped-grant reference for playbook access
//   jobId        authoritative Runner job id; exported to the child as
//                AGENT_RUNNER_JOB_ID (never taken from spec.env or the
//                parent environment)
//   workspaceRoot required workspace path (spawn cwd unless cwd is given)
//   cwd          optional spawn cwd override
//   binary       optional executable override (single token, no whitespace)
//   env          optional explicit child-env additions (validated)
//
// Child environment is constructed explicitly, never inherited wholesale:
// only an allowlist of parent variables (PATH/HOME/…) and each runtime's
// own provider-auth variables are copied, plus the Deck binding variables
// AGENT_DECK_URL, AGENT_DECK_ID, AGENT_DECK_WORKSPACE_ROOT,
// AGENT_DECK_RUN_TOKEN and AGENT_RUN_GRANT_REF taken from the spec, and
// AGENT_RUNNER_JOB_ID taken from the spec's authoritative jobId.
// Daemon/dealer secrets in the parent environment (any *SECRET*, *LINEAR*,
// *PASSWORD*, *_TOKEN*, *_API_KEY* not on the runtime auth allowlist, …)
// are never copied into the child env, MCP config, argv or events.
// ---------------------------------------------------------------------------

export const LAUNCH_RUNTIMES = Object.freeze(["claude", "codex", "cursor", "muse"]);
export const SANDBOX_MODES = Object.freeze([
  "read-only",
  "workspace-write",
  "danger-full-access",
]);

export class LaunchAdapterError extends Error {
  constructor(message, code = "UNSUPPORTED") {
    super(message);
    this.name = "LaunchAdapterError";
    this.code = code;
  }
}

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const fail = (errors) => {
  throw new LaunchAdapterError(errors.join("; "));
};

function deepFreeze(value) {
  if (value && typeof value === "object") {
    for (const child of Object.values(value)) deepFreeze(child);
    Object.freeze(value);
  }
  return value;
}

// Per-runtime facts, grounded in each CLI's own --help:
// - binary: the non-interactive entry point (`codex exec`, `muse exec`,
//   `claude --print`, `cursor-agent --print`).
// - authEnv: the runtime's own provider credential variables. These are
//   the only secret-shaped parent variables ever copied to the child.
// - efforts: valid pins.effort values (RUNTIME_EFFORTS in protocol.js,
//   the same table submit-time validation uses); null means the CLI
//   has no effort flag (Cursor takes effort inside the model string
//   instead).
// - profile: whether pins.profile maps to a native flag.
const RUNTIME_INFO = Object.freeze({
  claude: {
    binary: "claude",
    authEnv: ["ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN"],
    efforts: RUNTIME_EFFORTS.claude,
    profile: false,
  },
  codex: {
    binary: "codex",
    authEnv: ["OPENAI_API_KEY", "CODEX_HOME"],
    efforts: RUNTIME_EFFORTS.codex,
    profile: true,
  },
  cursor: {
    binary: "cursor-agent",
    authEnv: ["CURSOR_API_KEY", "CURSOR_API_KEY_FILE"],
    efforts: RUNTIME_EFFORTS.cursor,
    profile: false,
  },
  muse: {
    binary: "muse",
    authEnv: [],
    efforts: RUNTIME_EFFORTS.muse,
    profile: true,
  },
});

// Parent variables safe to copy into every child, plus runtime auth above.
const BASE_ENV_ALLOWLIST = ["PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TERM", "SHELL"];

// Secret-shaped names are denied everywhere except the explicit allowlists
// applied by name in buildChildEnv. The Deck binding names are set by the
// builder itself from the spec, never copied from the parent environment.
const DENIED_ENV_RE = /(SECRET|PASSWORD|PASSWD|PRIVATE_?KEY|LINEAR|DAEMON|DEALER|CREDENTIAL|AUTHORIZATION|API_?KEY|_TOKEN$|TOKEN$)/i;
const RESERVED_ENV_KEYS = new Set([
  "AGENT_DECK_URL",
  "AGENT_DECK_ID",
  "AGENT_DECK_WORKSPACE_ROOT",
  "AGENT_DECK_RUN_TOKEN",
  "AGENT_RUN_GRANT_REF",
  "AGENT_RUNNER_JOB_ID",
  "TMPDIR",
]);

/** Replace every occurrence of each secret value in `text` with [REDACTED]. */
export function redactSecrets(text, values = []) {
  let out = String(text);
  for (const value of values) {
    if (isNonEmptyString(value)) out = out.split(value).join("[REDACTED]");
  }
  return out;
}

/** Secret values present in a parent env that must never reach a child. */
function deniedParentValues(runtime, parentEnv) {
  const allowed = new Set([
    ...BASE_ENV_ALLOWLIST,
    ...RUNTIME_INFO[runtime].authEnv,
    ...RESERVED_ENV_KEYS,
  ]);
  const values = [];
  for (const [key, value] of Object.entries(parentEnv ?? {})) {
    if (allowed.has(key)) continue;
    // Values shorter than 4 chars cannot meaningfully leak and would
    // false-positive every embedding/redaction substring check (a "1"
    // flag value would reject any env text containing a digit).
    if (DENIED_ENV_RE.test(key) && isNonEmptyString(value) && value.length >= 4) values.push(value);
  }
  return values;
}

function assertNoDeniedValues(label, text, deniedValues) {
  for (const value of deniedValues) {
    if (typeof text === "string" && text.includes(value)) {
      fail([`${label} must not embed a parent-environment secret value`]);
    }
  }
}

// -- Meta-served models on the Claude runtime --------------------------------
//
// Agent Dealer's "Ember Dev" runs Claude Code against Meta's
// Anthropic-compatible API with a Meta model (`muse-ember-*`). The model id
// alone means nothing to Anthropic (`[claude-code:unrecognized_model]`), so
// the node routes such a launch itself: base URL, auth token, model aliases
// and a per-run Claude config dir that keeps the operator's Anthropic login
// out of the child. The Meta key is node-local — `META_API_KEY` in the node
// environment or the operator's Muse login
// (`$XDG_CONFIG_HOME/muse/auth.json` → `providers.meta.api_key`) — and is
// never carried on the job.

export const META_CLAUDE_BASE_URL = "https://api.meta.ai";
export const META_API_KEY_ENV = "META_API_KEY";
const META_CLAUDE_MODEL_RE = /^muse-ember-[A-Za-z0-9._-]+$/;
// Subdirectory of the run's scratch dir used as CLAUDE_CONFIG_DIR.
export const META_CLAUDE_CONFIG_SUBDIR = ".claude-meta";

// -- Node Claude account ------------------------------------------------------
//
// AGENT_RUNNER_CLAUDE_CONFIG_DIR names the Claude config dir (the login) this
// node runs its Claude jobs on, so a host can keep jobs off the operator's
// own account under HOME. The node maps it to CLAUDE_CONFIG_DIR for Claude
// jobs and for its own Claude sign-in probe only. A plain CLAUDE_CONFIG_DIR
// is never copied from the node env: the dispatcher and its hooks share the
// same env file and must not switch account by accident.
export const NODE_CLAUDE_CONFIG_DIR_ENV = "AGENT_RUNNER_CLAUDE_CONFIG_DIR";

/** The node's Claude config dir for jobs, or null when unset. Fails when not absolute. */
export function nodeClaudeConfigDir(env = process.env) {
  const value = env?.[NODE_CLAUDE_CONFIG_DIR_ENV]?.trim();
  if (!value) return null;
  if (!isAbsolute(value)) fail([`${NODE_CLAUDE_CONFIG_DIR_ENV} must be an absolute path`]);
  return value;
}

/** True when a Claude launch names a Meta-served model. */
export function isMetaClaudeModel(runtime, model) {
  return runtime === "claude" && typeof model === "string" && META_CLAUDE_MODEL_RE.test(model);
}

/** Operator Muse login file: `$XDG_CONFIG_HOME/muse/auth.json` or `~/.config/muse/auth.json`. */
export function metaAuthFilePath(env = process.env) {
  const configHome = env?.XDG_CONFIG_HOME?.trim() || join(env?.HOME || process.env.HOME || "", ".config");
  return join(configHome, "muse", "auth.json");
}

/**
 * The node-local Meta credential resolution: `META_API_KEY` in `env` wins,
 * otherwise `providers.meta.api_key` from the Muse login. Returns the key
 * (for launch setup only) plus `source` — `"env"`, `"muse-auth"` or null —
 * the only part of this resolution that may ever be published. Never throws
 * and never logs.
 */
export function readMetaCredential(env = process.env, { readFile = readFileSync } = {}) {
  const fromEnv = env?.[META_API_KEY_ENV]?.trim();
  if (fromEnv) return { key: fromEnv, source: "env" };
  try {
    const parsed = JSON.parse(readFile(metaAuthFilePath(env), "utf8"));
    const key = parsed?.providers?.meta?.api_key;
    if (typeof key === "string" && key.trim()) return { key: key.trim(), source: "muse-auth" };
  } catch {
    // Missing or malformed login: the launch fails closed in buildChildEnv.
  }
  return { key: null, source: null };
}

/**
 * The node-local Meta API key, or null. `META_API_KEY` in `env` wins;
 * otherwise `providers.meta.api_key` from the Muse login. Never throws and
 * never logs.
 */
export function readMetaApiKey(env = process.env, { readFile = readFileSync } = {}) {
  return readMetaCredential(env, { readFile }).key;
}

/**
 * The parent environment a launch is built from, with the node-local Meta
 * key resolved into `META_API_KEY` when (and only when) the spec is a
 * Claude launch on a Meta-served model. Every other launch gets
 * `parentEnv` unchanged, so no file is read for it.
 */
// Cursor's Linux sandbox needs unprivileged user namespaces. Ubuntu 23.10+
// restricts them per binary through AppArmor
// (kernel.apparmor_restrict_unprivileged_userns = 1). With no profile for
// cursor-agent's `cursorsandbox` helper, cursor-agent exits at startup with
// "Sandbox mode is enabled but not available on this system". Hosts grant
// the helper userns with a per-binary AppArmor profile (agent-box installs
// `cursor-userns`), so the sysctl alone does not decide: when it is set,
// cursor-agent's own sandbox probe does.
export const APPARMOR_USERNS_SYSCTL = "/proc/sys/kernel/apparmor_restrict_unprivileged_userns";
export const CURSOR_SANDBOX_PROBE_ARGS = Object.freeze(["sandbox", "run", "/bin/true"]);
const CURSOR_SANDBOX_PROBE_TIMEOUT_MS = 30_000;
const CURSOR_SANDBOX_CACHE_MS = 10 * 60_000;
const cursorSandboxCache = new Map();

/** Run `cursor-agent sandbox run /bin/true`; true when it exits 0. */
export function probeCursorSandbox({ binary = RUNTIME_INFO.cursor.binary, env = process.env, execFileSyncFn = execFileSync } = {}) {
  try {
    execFileSyncFn(binary, CURSOR_SANDBOX_PROBE_ARGS, {
      cwd: tmpdir(),
      env,
      stdio: "ignore",
      timeout: CURSOR_SANDBOX_PROBE_TIMEOUT_MS,
    });
    return true;
  } catch {
    return false;
  }
}

/**
 * Whether cursor-agent's sandbox can start on this host. Non-Linux hosts and
 * Linux hosts without the AppArmor userns restriction: yes, with no probe.
 * Restricted Linux hosts: cursor-agent's own sandbox probe decides (a
 * per-binary profile may grant the helper userns). Probe results are cached
 * per binary for ten minutes, so a newly loaded profile is picked up.
 */
export function cursorSandboxAvailable({
  platform = process.platform,
  readFile = readFileSync,
  probe = probeCursorSandbox,
  env = process.env,
  binary = RUNTIME_INFO.cursor.binary,
  now = Date.now,
  cache = cursorSandboxCache,
} = {}) {
  if (platform !== "linux") return true;
  try {
    if (String(readFile(APPARMOR_USERNS_SYSCTL, "utf8")).trim() !== "1") return true;
  } catch {
    return true;
  }
  const key = `${binary}\0${env?.PATH ?? ""}`;
  const hit = cache.get(key);
  if (hit && now() - hit.at < CURSOR_SANDBOX_CACHE_MS) return hit.available;
  const available = probe({ binary, env }) === true;
  cache.set(key, { available, at: now() });
  return available;
}

export const CURSOR_SANDBOX_UNAVAILABLE_WARNING =
  "warning: cursor sandbox unavailable on this host (`cursor-agent sandbox run /bin/true` failed under " +
  "kernel.apparmor_restrict_unprivileged_userns=1); launched with --sandbox disabled. " +
  "Load an AppArmor profile granting userns to cursor-agent's cursorsandbox helper (agent-box: cursor-userns).";

const hostLaunchOptions = (runtime, parentEnv) =>
  runtime === "cursor" ? { cursorSandboxAvailable: cursorSandboxAvailable({ env: parentEnv }) } : {};

export function resolveLaunchParentEnv(runtime, spec, parentEnv = process.env, options = {}) {
  if (!isMetaClaudeModel(runtime, spec?.model)) return parentEnv;
  if (isNonEmptyString(parentEnv?.[META_API_KEY_ENV]?.trim())) return parentEnv;
  const key = readMetaApiKey(parentEnv, options);
  return key ? { ...parentEnv, [META_API_KEY_ENV]: key } : parentEnv;
}

// -- local capability discovery (shared by run setup and node reports) -------
//
// The same facts launch setup resolves here — installed binaries, each
// CLI's own sign-in verdict, and Meta resolved through `META_API_KEY`
// or the Muse login fallback — are published as a safe capability view
// so node discovery
// (registration, heartbeat, node listing) and eligibility agree with what a
// launch on this node would actually do. The view carries booleans,
// provider names and sign-in state/reason strings only: no credential
// value, path, probe output or env content ever enters
// it, and `sanitizeRuntimeCapabilities` re-derives it from untrusted input
// before anything is stored or reported.

/** Provider names a capability view may carry. */
export const RUNTIME_CAPABILITY_PROVIDERS = Object.freeze(["anthropic", "meta", "openai", "cursor"]);
const CAPABILITY_PROVIDER_SET = new Set(RUNTIME_CAPABILITY_PROVIDERS);

/** Whether `binary` resolves to an executable on `env.PATH` (or as a path). */
export function binaryOnPath(binary, env = process.env) {
  if (!isNonEmptyString(binary)) return false;
  const executable = (path) => {
    try {
      accessSync(path, fsConstants.X_OK);
      return true;
    } catch {
      return false;
    }
  };
  if (binary.includes("/")) return executable(binary);
  for (const dir of String(env?.PATH ?? "").split(":").filter(Boolean)) {
    if (executable(join(dir, binary))) return true;
  }
  return false;
}

/**
 * The one sign-in probe table: one row per runtime, naming the binary
 * and the CLI's own status command. For claude/codex the status command
 * exits non-zero when signed out, so its exit code decides (their
 * output is discarded). Cursor is different: `cursor-agent status`
 * exits 0 even when signed out, so its JSON output is read instead
 * (`--format json`, the same read `cursorLoginFingerprint` makes) and
 * only a status that positively reports a login counts as `yes`;
 * unreadable output is `unknown`, never `yes`. Only the resulting
 * state (`yes` | `no` | `unknown`) and a short templated reason cross
 * the wire — no probe output is ever stored or reported. Muse has no
 * status command (ticket non-goal): its sign-in stays the auth-file
 * check below.
 */
export const RUNTIME_PROBES = Object.freeze({
  claude: Object.freeze({ binary: "claude", args: Object.freeze(["auth", "status"]), envKeys: Object.freeze(["ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN"]) }),
  codex: Object.freeze({ binary: "codex", args: Object.freeze(["login", "status"]), envKeys: Object.freeze(["OPENAI_API_KEY"]) }),
  cursor: Object.freeze({ binary: "cursor-agent", args: Object.freeze(["status", "--format", "json"]), envKeys: Object.freeze(["CURSOR_API_KEY"]) }),
});

/**
 * Cursor sign-in verdict from `cursor-agent status --format json`
 * output: `"yes"` only when the status positively reports a login
 * (an access token, or a logged-in account identity/message), `"no"`
 * when it reports no login (no access token, or "Not logged in"), and
 * `"unknown"` for anything that cannot be read either way — including
 * malformed/truncated JSON, whose raw text is never scraped for a
 * login. A plain-text "Not logged in" / logged-in line (older CLIs
 * without `--format`) reads the same way. The output text itself
 * never leaves this probe.
 */
function cursorSignInVerdict(text) {
  const raw = typeof text === "string" ? text : "";
  const trimmed = raw.trim();
  if (!trimmed) return "unknown";
  let parsed = null;
  let parsedOk = false;
  try {
    parsed = JSON.parse(raw);
    parsedOk = true;
  } catch {
    parsedOk = false;
  }
  if (parsedOk) {
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return "unknown";
    const message = typeof parsed.message === "string" ? parsed.message : "";
    if (/not logged in/i.test(message)) return "no";
    if (parsed.hasAccessToken === false) return "no";
    if (parsed.hasAccessToken === true || parsed.hasRefreshToken === true) return "yes";
    const identity = [
      parsed.user_id, parsed.userId, parsed.account_id, parsed.accountId,
      parsed.id, parsed.email,
      parsed.user?.id, parsed.user?.user_id, parsed.user?.userId, parsed.user?.email,
      parsed.account?.id, parsed.account?.account_id, parsed.account?.accountId, parsed.account?.email,
    ];
    if (identity.some((v) => typeof v === "string" && v.trim())) return "yes";
    if (/\b(?:logged|signed) in\b/i.test(message)) return "yes";
    return "unknown";
  }
  // The probe asked for JSON: output that looks like JSON but does
  // not parse (truncated, malformed) is unreadable — `unknown`,
  // never a `yes` scraped from arbitrary raw text.
  if (/^[{\[]/.test(trimmed)) return "unknown";
  // Plain-text fallback for older CLIs that ignore `--format json`
  // and print a human line: "Not logged in" anywhere is a `no`, and
  // a line that itself reports a login (line-anchored) is a `yes`.
  // Merely containing the words somewhere in arbitrary output is
  // neither.
  if (/not logged in/i.test(raw)) return "no";
  if (/^[ \t]*(?:logged|signed) in\b/im.test(raw)) return "yes";
  return "unknown";
}

/** Default timeout for one CLI sign-in probe, in milliseconds. */
export const PROBE_TIMEOUT_MS = 5_000;

/**
 * Probe one runtime's sign-in state: an env key counts as `yes` without
 * probing; otherwise the CLI's own status command decides. For
 * claude/codex that is the exit code (0 = signed in, output discarded);
 * for cursor the exit code proves nothing (it is 0 when signed out),
 * so the JSON status output decides and unreadable output is
 * `unknown`. Returns `{ state, reason }` with reason one of the short
 * templated forms (`yes: signed in via claude auth status`,
 * `no: claude auth status exited 1`, `no: binary not found`,
 * `unknown: probe timed out`). Probe output is never returned.
 */
export function probeRuntimeSignIn(runtime, {
  env = process.env,
  binaryAvailable = (name) => binaryOnPath(name, env),
  probeTimeoutMs = PROBE_TIMEOUT_MS,
  execFileSyncFn = execFileSync,
} = {}) {
  const spec = RUNTIME_PROBES[runtime];
  if (!spec) return { state: "unknown", reason: "unknown: state unknown" };
  for (const key of spec.envKeys) {
    if (isNonEmptyString(env?.[key]?.trim())) {
      return { state: "yes", reason: `yes: ${key} present` };
    }
  }
  if (binaryAvailable(spec.binary) !== true) {
    return { state: "no", reason: "no: binary not found" };
  }
  const command = runtime === "cursor" ? `${spec.binary} status` : `${spec.binary} ${spec.args.join(" ")}`;
  let probeEnv = env;
  if (runtime === "claude") {
    let claudeConfigDir = null;
    try {
      claudeConfigDir = nodeClaudeConfigDir(env);
    } catch {
      return { state: "no", reason: "no: not signed in" };
    }
    if (claudeConfigDir) probeEnv = { ...env, CLAUDE_CONFIG_DIR: claudeConfigDir };
  }
  try {
    if (runtime === "cursor") {
      // Exit 0 proves nothing for cursor-agent (it exits 0 signed
      // out): capture the JSON status and let what it reports about
      // the login decide. The output itself is discarded after the
      // verdict — only the templated state/reason below crosses out.
      const out = execFileSyncFn(spec.binary, spec.args, {
        env: probeEnv, timeout: probeTimeoutMs, encoding: "utf8",
        stdio: ["ignore", "pipe", "ignore"], windowHide: true,
      });
      const verdict = cursorSignInVerdict(Buffer.isBuffer(out) ? out.toString("utf8") : String(out ?? ""));
      if (verdict === "yes") return { state: "yes", reason: `yes: signed in via ${command}` };
      if (verdict === "no") return { state: "no", reason: "no: not signed in" };
      return { state: "unknown", reason: "unknown: state unknown" };
    }
    execFileSyncFn(spec.binary, spec.args, {
      env: probeEnv, timeout: probeTimeoutMs, stdio: "ignore", windowHide: true,
    });
    return { state: "yes", reason: `yes: signed in via ${command}` };
  } catch (error) {
    if (error?.code === "ETIMEDOUT" || (error?.killed === true && (error?.signal === "SIGTERM" || error?.signal === "SIGKILL"))) {
      return { state: "unknown", reason: "unknown: probe timed out" };
    }
    if (error?.code === "ENOENT") {
      return { state: "no", reason: "no: binary not found" };
    }
    const code = Number.isInteger(error?.status) ? error.status : 1;
    return { state: "no", reason: `no: ${command} exited ${code}` };
  }
}

// -- measured node facts (v2 report, NOT-1833) ---------------------------------
//
// Alongside the sign-in view, discovery measures the node itself as the
// job user sees it: OS and architecture, whether a container engine
// actually answers (a present binary with a dead daemon is NOT a working
// container capability), the node-local browser tool, and Xcode on
// macOS, plus normalized versions for claude, codex, gh, git and node.
// The facts ride the same sanitized capability view as the sign-in
// report, so enrolment and every heartbeat carry them to the fleet
// read; the NOT-1834 eligibility gate consumes the conforming
// profile's entries at submit and claim.
//
// Probe output safety is the same rule as the sign-in probes, stricter:
// a version probe keeps ONLY the first version-shaped token in the
// output (`normalizeVersion`) and discards everything else, and a
// failed probe's stdout/stderr/error text is never read at all — only
// the branch taken (absent binary, timed out, exited non-zero, no
// version token) is recorded, as one of the fixed failure reasons
// below. Marker text injected into a probe's stdout or stderr therefore
// cannot reach a stored report or the fleet output.

/** Node-report contract version the measured facts are reported under. */
export const NODE_REPORT_CONTRACT_VERSION = "2.0.0";
/** Conformance profile version: the one definition lives in node-profile.js (re-exported above). */
/** Closed v2 capability names, in report order. */
export const NODE_CAPABILITY_NAMES = Object.freeze(["os", "arch", "container", "browser", "xcode"]);
/** Tools whose versions a measured report normalizes. */
export const TOOL_VERSION_NAMES = Object.freeze(["claude", "codex", "gh", "git", "node"]);
/**
 * The only failure reasons a measured probe may report. `unsupported-profile`
 * is the v2 profile vocabulary's reader-side reason; the rest name the
 * probe outcome branch. Raw probe output never becomes a reason.
 */
export const NODE_PROBE_FAILURE_REASONS = Object.freeze([
  "binary-not-found", "daemon-unavailable", "probe-failed",
  "version-unavailable", "unsupported-profile",
]);
const NODE_CAPABILITY_SET = new Set(NODE_CAPABILITY_NAMES);
const NODE_PROBE_FAILURE_SET = new Set(NODE_PROBE_FAILURE_REASONS);
const TOOL_VERSION_PROBES = Object.freeze({
  claude: Object.freeze({ binary: "claude", args: Object.freeze(["--version"]) }),
  codex: Object.freeze({ binary: "codex", args: Object.freeze(["--version"]) }),
  gh: Object.freeze({ binary: "gh", args: Object.freeze(["--version"]) }),
  git: Object.freeze({ binary: "git", args: Object.freeze(["--version"]) }),
  node: Object.freeze({ binary: "node", args: Object.freeze(["--version"]) }),
});

/**
 * Extract the one version-shaped token from raw probe output: the first
 * `v?N.N(.N)?` (with an optional `-`/`+` suffix) in the text, returned
 * without a leading `v`. Anything else in the output — banners, paths,
 * marker text — is discarded, so only a bounded version string can ever
 * leave a probe. Returns null when the output carries no version token.
 *
 * The bound is structural, not just a total length: each numeric core
 * component is capped, and a suffix survives only when it has at most
 * four segments of at most eight characters each and the whole token
 * fits in 64 characters. A suffix outside that bound — marker text
 * glued onto a valid version, say — is dropped wholesale and only the
 * numeric core is kept, so no unbounded (or partial) payload rides the
 * token into `versions`, `clients.*.version`, or a capability version.
 */
export function normalizeVersion(raw) {
  const text = Buffer.isBuffer(raw)
    ? raw.toString("utf8")
    : typeof raw === "string" ? raw : "";
  const match = /v?(\d+\.\d+(?:\.\d+)?)/.exec(text);
  if (!match) return null;
  const core = match[1];
  if (core.split(".").some((part) => part.length > 10)) return null;
  const rest = text.slice(match.index + match[0].length);
  const suffixMatch = /^([-+][0-9A-Za-z]+(?:[.-][0-9A-Za-z]+)*)/.exec(rest);
  if (!suffixMatch) return core;
  const suffix = suffixMatch[1];
  const segments = suffix.slice(1).split(/[.-]/);
  const bounded = segments.length <= 4
    && segments.every((segment) => segment.length <= 8)
    && core.length + suffix.length <= 64;
  return bounded ? core + suffix : core;
}

// Run one version-shaped probe as the job user (the node's own env) and
// keep only the normalized version token. Never throws and never reads
// the error's stdout/stderr/message: the outcome is `{ version, reason }`
// with `reason` null on success or one fixed failure reason otherwise.
// The timeout kill is SIGKILL, not execFileSync's default SIGTERM: a
// hung or TERM-ignoring binary would otherwise keep the synchronous
// probe (and with it node enrolment/startup) waiting forever — the
// timeout must be a hard bound.
function runVersionProbe(binary, args, { env, binaryAvailable, probeTimeoutMs, execFileSyncFn }) {
  if (binaryAvailable(binary) !== true) return { version: null, reason: "binary-not-found" };
  let out;
  try {
    out = execFileSyncFn(binary, args, {
      env, timeout: probeTimeoutMs, killSignal: "SIGKILL", encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"], windowHide: true, maxBuffer: 64 * 1024,
    });
  } catch (error) {
    if (error?.code === "ENOENT") return { version: null, reason: "binary-not-found" };
    return { version: null, reason: "probe-failed" };
  }
  const version = normalizeVersion(out);
  return version === null
    ? { version: null, reason: "version-unavailable" }
    : { version, reason: null };
}

/**
 * Probe one tool's version (`claude|codex|gh|git|node --version`):
 * `{ version, reason }` — the normalized version token, or null plus a
 * fixed failure reason. Raw output never leaves this probe.
 */
export function probeToolVersion(name, {
  env = process.env,
  binaryAvailable = (n) => binaryOnPath(n, env),
  probeTimeoutMs = PROBE_TIMEOUT_MS,
  execFileSyncFn = execFileSync,
} = {}) {
  const spec = TOOL_VERSION_PROBES[name];
  if (!spec) return { version: null, reason: "version-unavailable" };
  return runVersionProbe(spec.binary, spec.args, { env, binaryAvailable, probeTimeoutMs, execFileSyncFn });
}

/**
 * Whether this node can actually run containers: the `docker` binary
 * must exist AND `docker version --format {{.Server.Version}}` must
 * succeed against its daemon. An absent binary or an unusable daemon
 * both give `available: false` — presence of the CLI alone never
 * advertises the capability. The server-scoped format matters: plain
 * `docker version` prints the Client section first, so its first
 * version token is the CLI's, not the daemon's whose availability is
 * being measured. On success the version is that server token; a
 * daemon that answers without one still counts as working, with its
 * failure reason recorded as `version-unavailable`.
 */
export function probeContainerCapability({
  env = process.env,
  binaryAvailable = (n) => binaryOnPath(n, env),
  probeTimeoutMs = PROBE_TIMEOUT_MS,
  execFileSyncFn = execFileSync,
} = {}) {
  if (binaryAvailable("docker") !== true) {
    return { available: false, version: null, reason: "binary-not-found" };
  }
  let out;
  try {
    // SIGKILL on timeout for the same hard-bound reason as
    // `runVersionProbe`: a hung docker CLI must never wedge discovery.
    out = execFileSyncFn("docker", ["version", "--format", "{{.Server.Version}}"], {
      env, timeout: probeTimeoutMs, killSignal: "SIGKILL", encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"], windowHide: true, maxBuffer: 64 * 1024,
    });
  } catch (error) {
    if (error?.code === "ENOENT") return { available: false, version: null, reason: "binary-not-found" };
    return { available: false, version: null, reason: "daemon-unavailable" };
  }
  const version = normalizeVersion(out);
  return version === null
    ? { available: true, version: null, reason: "version-unavailable" }
    : { available: true, version, reason: null };
}

/**
 * Xcode as the job user sees it: on macOS, `xcodebuild -version` must
 * answer with a version token. Off macOS the capability simply does not
 * exist here (`reason: null` — absence is not a probe failure).
 */
export function probeXcodeCapability({
  env = process.env,
  platform = process.platform,
  binaryAvailable = (n) => binaryOnPath(n, env),
  probeTimeoutMs = PROBE_TIMEOUT_MS,
  execFileSyncFn = execFileSync,
} = {}) {
  if (platform !== "darwin") return { available: false, version: null, reason: null };
  const result = runVersionProbe("xcodebuild", ["-version"], { env, binaryAvailable, probeTimeoutMs, execFileSyncFn });
  return { available: result.version !== null, version: result.version, reason: result.reason };
}

// Sanitizers for the measured facts, applied by
// `sanitizeRuntimeCapabilities` to any view (measured or hand-built):
// only the closed capability names, deduped, with per-name version
// shapes survive; tool versions keep only their normalized token;
// failure reasons keep only the fixed vocabulary. Anything smuggled
// into one of these fields is dropped or re-derived, never stored.
function sanitizeCapabilityVersion(name, raw) {
  if (typeof raw !== "string" || raw.length === 0 || raw.length > 64) return null;
  if (name === "os") {
    return /^(?:[a-z][a-z0-9]*-)?[0-9][0-9A-Za-z.-]*$/.test(raw) || /^[a-z][a-z0-9]*$/.test(raw)
      ? raw : null;
  }
  if (name === "arch") return /^[a-z0-9_][a-z0-9_-]*$/i.test(raw) ? raw : null;
  return normalizeVersion(raw);
}

function sanitizeNodeReport(raw) {
  if (!isObject(raw)) return null;
  if (raw.contractVersion !== undefined && raw.contractVersion !== NODE_REPORT_CONTRACT_VERSION) return null;
  const profileRaw = isObject(raw.profile) ? raw.profile : {};
  const profileVersion = normalizeVersion(profileRaw.version);
  if (profileVersion === null || !/^\d+\.\d+\.\d+$/.test(profileVersion)) return null;
  const failed = profileRaw.status === "failed";
  const profile = {
    version: profileVersion,
    status: failed ? "failed" : "conforms",
    reason: failed
      ? (NODE_PROBE_FAILURE_SET.has(profileRaw.reason) ? profileRaw.reason : "probe-failed")
      : null,
  };
  const capabilities = [];
  const seen = new Set();
  for (const entry of Array.isArray(raw.capabilities) ? raw.capabilities : []) {
    if (!isObject(entry) || !NODE_CAPABILITY_SET.has(entry.name) || seen.has(entry.name)) continue;
    seen.add(entry.name);
    capabilities.push({ name: entry.name, version: sanitizeCapabilityVersion(entry.name, entry.version) });
  }
  capabilities.sort((a, b) => NODE_CAPABILITY_NAMES.indexOf(a.name) - NODE_CAPABILITY_NAMES.indexOf(b.name));
  return { contractVersion: NODE_REPORT_CONTRACT_VERSION, profile, capabilities };
}

function sanitizeToolVersions(raw) {
  if (!isObject(raw)) return null;
  const out = {};
  for (const name of TOOL_VERSION_NAMES) out[name] = normalizeVersion(raw[name]);
  return out;
}

function sanitizeProbeFailures(raw) {
  if (!isObject(raw)) return null;
  const out = {};
  for (const name of [...TOOL_VERSION_NAMES, "container", "xcode"]) {
    if (NODE_PROBE_FAILURE_SET.has(raw[name])) out[name] = raw[name];
  }
  return Object.keys(out).length > 0 ? out : null;
}

// -- worker MCP servers (NOT-1820) ----------------------------------------------
//
// A node may carry node-local MCP servers a job can require by name
// (`requires: ["tool:browser"]`). At startup the node reads the file named
// by RUNNER_WORKER_MCP_SERVERS_FILE (an absolute path, conventionally
// ~/.config/agent-cloud/worker-mcp-servers.json) and serves only the names
// in RUNNER_WORKER_MCP_ALLOWED_NAMES (pilot: "browser"). The file maps a
// name to `{ command, args?, tools: { edit: [...], readonly: [...] } }`
// (a top-level `mcpServers` map or a list of `{name, ...}` entries reads
// the same way). A missing or malformed file — or a malformed entry —
// simply leaves that server unoffered: the node keeps running, it just
// never advertises the capability and never attaches the server. The
// command is node-local provisioning and NEVER enters the published
// capability report (only the tool name does), so it cannot leak to the
// dispatcher or the fleet read.

/** Env var naming the node-local worker MCP servers file (absolute path). */
export const WORKER_MCP_SERVERS_FILE_ENV = "RUNNER_WORKER_MCP_SERVERS_FILE";
/** Env var naming the comma-separated worker MCP server names allowed. */
export const WORKER_MCP_ALLOWED_NAMES_ENV = "RUNNER_WORKER_MCP_ALLOWED_NAMES";
/** The pilot worker MCP server name. */
export const BROWSER_MCP_SERVER_NAME = "browser";
/** Capability string a browser-capable node advertises. */
export const BROWSER_TOOL_CAPABILITY = "tool:browser";
/** Browser tools an edit job may call (readonly gets none). */
export const BROWSER_EDIT_TOOLS = Object.freeze([
  "browser_navigate", "browser_resize", "browser_wait_for",
  "browser_take_screenshot", "browser_snapshot", "browser_close",
]);
/** Tool names a published capability report may carry. */
export const KNOWN_TOOL_NAMES = Object.freeze([BROWSER_MCP_SERVER_NAME]);
const KNOWN_TOOL_NAME_SET = new Set(KNOWN_TOOL_NAMES);
const WORKER_MCP_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;
const WORKER_MCP_TOOL_RE = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;

/** Parse a RUNNER_WORKER_MCP_ALLOWED_NAMES value into a name list. */
export function parseWorkerMcpAllowedNames(value) {
  if (typeof value !== "string") return [];
  const names = [];
  for (const part of value.split(",")) {
    const name = part.trim();
    if (WORKER_MCP_NAME_RE.test(name) && !names.includes(name)) names.push(name);
  }
  return names;
}

/**
 * The exact pilot browser tool contract: `tools.edit` naming exactly the
 * six pilot tools (no subset, superset, substitution or duplicate) and
 * `tools.readonly` present and empty. Anything else — a missing `tools`
 * object or a missing list included — is not a browser entry a node may
 * advertise (`tool:browser`) or attach, because the declared edit list is
 * what becomes Claude permissions and Codex approval pins at launch.
 */
export function isValidBrowserTools(tools) {
  if (!isObject(tools)) return false;
  const { edit, readonly } = tools;
  if (!Array.isArray(readonly) || readonly.length !== 0) return false;
  return Array.isArray(edit)
    && edit.length === BROWSER_EDIT_TOOLS.length
    && new Set(edit).size === BROWSER_EDIT_TOOLS.length
    && edit.every((tool) => BROWSER_EDIT_TOOLS.includes(tool));
}

function workerMcpToolsOf(name, entry) {
  if (name === BROWSER_MCP_SERVER_NAME) {
    if (!isValidBrowserTools(entry.tools)) return null;
    return { edit: [...BROWSER_EDIT_TOOLS], readonly: [] };
  }
  if (entry.tools === undefined) return { edit: [], readonly: [] };
  if (!isObject(entry.tools)) return null;
  const out = {};
  for (const mode of ["edit", "readonly"]) {
    const list = entry.tools[mode];
    if (list === undefined) { out[mode] = []; continue; }
    if (!Array.isArray(list) || list.some((t) => typeof t !== "string" || !WORKER_MCP_TOOL_RE.test(t))) return null;
    out[mode] = [...new Set(list)];
  }
  return out;
}

function workerMcpEntryOf(name, entry) {
  if (!isObject(entry)) return null;
  if (!isNonEmptyString(entry.command) || /\s/.test(entry.command)) return null;
  if (entry.args !== undefined && (!Array.isArray(entry.args) || entry.args.some((a) => typeof a !== "string"))) return null;
  const tools = workerMcpToolsOf(name, entry);
  if (tools === null) return null;
  return {
    name,
    command: entry.command,
    ...(Array.isArray(entry.args) && entry.args.length > 0 ? { args: [...entry.args] } : {}),
    tools,
  };
}

/**
 * Parse worker-MCP-servers file text into `{ <name>: entry }` for the
 * allowed names only. Any malformation (bad JSON, a non-object document,
 * a bad command/args/tools on an entry) drops just that entry — never
 * throws — so a bad file can never stop the node starting.
 */
export function parseWorkerMcpServers(text, { allowedNames = [] } = {}) {
  let parsed;
  try {
    parsed = JSON.parse(Buffer.isBuffer(text) ? text.toString("utf8") : String(text ?? ""));
  } catch {
    return {};
  }
  const allowed = new Set(allowedNames);
  const entries = [];
  if (Array.isArray(parsed)) {
    for (const entry of parsed) {
      if (isObject(entry) && typeof entry.name === "string") entries.push([entry.name, entry]);
    }
  } else if (isObject(parsed)) {
    const map = isObject(parsed.mcpServers) ? parsed.mcpServers : parsed;
    for (const [name, entry] of Object.entries(map)) entries.push([name, entry]);
  } else {
    return {};
  }
  const out = {};
  for (const [name, entry] of entries) {
    if (!allowed.has(name) || out[name] !== undefined) continue;
    const normalized = workerMcpEntryOf(name, entry);
    if (normalized) out[name] = normalized;
  }
  return out;
}

/**
 * Read the node's worker MCP servers from `RUNNER_WORKER_MCP_SERVERS_FILE`
 * (absolute path only) filtered by `RUNNER_WORKER_MCP_ALLOWED_NAMES`
 * (defaulting to the pilot `browser` when the variable is unset).
 * Missing, relative-path, unreadable or malformed input yields `{}` —
 * the node runs without those capabilities instead of failing startup.
 */
export function readWorkerMcpServers({ env = process.env, readFile = readFileSync } = {}) {
  const file = env?.[WORKER_MCP_SERVERS_FILE_ENV] ?? env?.AGENT_RUNNER_WORKER_MCP_SERVERS_FILE;
  if (!isNonEmptyString(file) || !isAbsolute(file)) return {};
  const allowedRaw = env?.[WORKER_MCP_ALLOWED_NAMES_ENV] ?? env?.AGENT_RUNNER_WORKER_MCP_ALLOWED_NAMES;
  const allowedNames = allowedRaw === undefined
    ? [BROWSER_MCP_SERVER_NAME]
    : parseWorkerMcpAllowedNames(allowedRaw);
  if (allowedNames.length === 0) return {};
  try {
    return parseWorkerMcpServers(readFile(file, "utf8"), { allowedNames });
  } catch {
    return {};
  }
}

/** Alias for readWorkerMcpServers (env-reading wording). */
export const workerMcpServersFromEnv = readWorkerMcpServers;

function museAuthProviderList(env, readFile) {
  try {
    const parsed = JSON.parse(readFile(metaAuthFilePath(env), "utf8"));
    const providers = isObject(parsed?.providers) ? parsed.providers : {};
    const named = [];
    for (const [name, entry] of Object.entries(providers)) {
      const key = entry?.api_key;
      if (typeof key === "string" && key.trim()) {
        named.push(CAPABILITY_PROVIDER_SET.has(name) ? name : "meta");
      }
    }
    return [...new Set(named)];
  } catch {
    return [];
  }
}

/**
 * Discover this node's live client/model capabilities: for each launch
 * runtime (`claude`, `codex`, `cursor`, `muse`) whether its binary is
 * installed and whether the client is signed in, plus Meta availability
 * for Ember (`muse-ember-*` on the Claude runtime) via either supported
 * source (`META_API_KEY`, else the Muse login).
 *
 * Sign-in is the CLI's own word: claude/codex/cursor are probed with
 * their status commands (see `RUNTIME_PROBES`; claude/codex by exit
 * code, cursor by its reported login, and an env key counts as `yes`
 * without a probe). Muse keeps today's
 * auth-file check. Probe output is discarded and never enters the
 * result — only per-client `state` (`yes`|`no`|`unknown`) and a short
 * templated `reason` are published. Injectable seams
 * (`binaryAvailable`, `readFile`, `execFileSyncFn`, `probeTimeoutMs`)
 * keep tests on fixtures; `readFile` is authoritative only for the
 * Muse login file. The result is the safe published view only —
 * booleans, provider names, states/reasons and the Meta source name
 * (`"env"` | `"muse-auth"` | null), never a credential value.
 */
export function discoverLocalCapabilities({
  env = process.env,
  binaryAvailable = (name) => binaryOnPath(name, env),
  readFile = readFileSync,
  probeTimeoutMs,
  execFileSyncFn = execFileSync,
  fileExists: _fileExists,
  loginFor = null,
  loginFingerprints = null,
  workerMcpServers = null,
  platform = process.platform,
  arch = process.arch,
  osRelease: osReleaseFn = osRelease,
} = {}) {
  const meta = readMetaCredential(env, { readFile });
  const metaAvailable = meta.key !== null;
  const museProviders = museAuthProviderList(env, readFile);
  const probe = (runtime) => probeRuntimeSignIn(runtime, {
    env, binaryAvailable, probeTimeoutMs, execFileSyncFn,
  });
  const claudeProbe = probe("claude");
  const anthropicAvailable = claudeProbe.state === "yes";
  const codexProbe = probe("codex");
  const cursorProbe = probe("cursor");
  const museBinary = binaryAvailable(RUNTIME_INFO.muse.binary) === true;
  const museAuth = museProviders.length > 0 || metaAvailable;
  const museState = !museBinary
    ? { state: "no", reason: "no: binary not found" }
    : museProviders.length > 0
      ? { state: "yes", reason: "yes: muse auth file present" }
      : metaAvailable
        ? { state: "yes", reason: `yes: ${META_API_KEY_ENV} present` }
        : { state: "no", reason: "no: muse auth file missing" };
  const authOf = {
    claude: {
      ...claudeProbe,
      auth: anthropicAvailable || metaAvailable,
      providers: [
        ...(anthropicAvailable ? ["anthropic"] : []),
        ...(metaAvailable ? ["meta"] : []),
      ],
    },
    codex: {
      ...codexProbe,
      auth: codexProbe.state === "yes",
      providers: codexProbe.state === "yes" ? ["openai"] : [],
    },
    cursor: {
      ...cursorProbe,
      auth: cursorProbe.state === "yes",
      providers: cursorProbe.state === "yes" ? ["cursor"] : [],
    },
    muse: {
      ...museState,
      auth: museAuth,
      providers: [...new Set([...museProviders, ...(metaAvailable ? ["meta"] : [])])],
    },
  };
  // Measured node facts (NOT-1833): tool versions, a working container
  // engine, and Xcode, all probed as the job user through the same seams
  // as the sign-in probes. Probe failures are recorded only as fixed
  // reasons; raw output never enters the view (see the probe section).
  const probeOptions = {
    env, binaryAvailable, execFileSyncFn,
    ...(probeTimeoutMs !== undefined ? { probeTimeoutMs } : {}),
  };
  const failures = {};
  const versions = {};
  for (const name of TOOL_VERSION_NAMES) {
    const probed = probeToolVersion(name, probeOptions);
    versions[name] = probed.version;
    if (probed.reason !== null) failures[name] = probed.reason;
  }
  const containerProbe = probeContainerCapability(probeOptions);
  if (containerProbe.reason !== null) failures.container = containerProbe.reason;
  const xcodeProbe = probeXcodeCapability({ ...probeOptions, platform });
  if (xcodeProbe.reason !== null) failures.xcode = xcodeProbe.reason;
  const clients = {};
  for (const runtime of LAUNCH_RUNTIMES) {
    const binary = binaryAvailable(RUNTIME_INFO[runtime].binary) === true;
    const { auth, providers, state, reason } = authOf[runtime];
    const usableProviders = auth ? providers : providers.filter((name) => name === "meta");
    // Per-runtime login fingerprint (NOT-1541): a hash of identity ids
    // only, supplied by the caller (`loginFor` / `loginFingerprints`);
    // the sanitizer below keeps it only in the one safe shape, so a
    // fingerprint can never smuggle a credential into the report.
    let loginFingerprint = null;
    try {
      const supplied = loginFingerprints && typeof loginFingerprints === "object"
        ? loginFingerprints[runtime]
        : (typeof loginFor === "function" ? loginFor(runtime) : null);
      loginFingerprint = typeof supplied === "string" && supplied.length > 0 ? supplied : null;
    } catch { loginFingerprint = null; }
    clients[runtime] = {
      binary,
      auth: auth === true,
      available: binary && auth === true,
      provider: usableProviders[0] ?? null,
      providers: usableProviders,
      state,
      reason,
      // Normalized tool version for the two probed runtimes (NOT-1833);
      // the sanitizer keeps only the version token, never probe output.
      ...((runtime === "claude" || runtime === "codex") && versions[runtime] !== null
        ? { version: versions[runtime] }
        : {}),
      ...(loginFingerprint !== null ? { loginFingerprint } : {}),
    };
  }
  // Worker MCP servers (NOT-1820): read once per discovery from the
  // node's env (the startup file + allowed names); an explicit
  // `workerMcpServers` map/list overrides for doubles. Only the tool
  // NAMES are published — never a command.
  let toolNames = [];
  try {
    const supplied = workerMcpServers !== null && workerMcpServers !== undefined
      ? workerMcpServers
      : readWorkerMcpServers({ env, readFile });
    const names = Array.isArray(supplied)
      ? supplied.map((entry) => (typeof entry === "string" ? entry : entry?.name))
      : (isObject(supplied) ? Object.keys(supplied) : []);
    toolNames = names.filter((name) => KNOWN_TOOL_NAME_SET.has(name));
  } catch { toolNames = []; }
  // The v2 capability facts (NOT-1833): OS/architecture are always
  // offered; container only when a daemon actually answered; the
  // browser only when a valid node-local browser tool is configured
  // (its version is not probed — the MCP server is not a version
  // command — so it reports `version: null`); Xcode only when
  // `xcodebuild -version` answered on macOS.
  let releaseText = "";
  try { releaseText = typeof osReleaseFn === "function" ? String(osReleaseFn() ?? "") : ""; } catch { releaseText = ""; }
  const capabilities = [
    { name: "os", version: sanitizeCapabilityVersion("os", releaseText ? `${platform}-${releaseText}` : String(platform ?? "")) },
    { name: "arch", version: sanitizeCapabilityVersion("arch", String(arch ?? "")) },
    ...(containerProbe.available ? [{ name: "container", version: containerProbe.version }] : []),
    ...(toolNames.includes(BROWSER_MCP_SERVER_NAME) ? [{ name: "browser", version: null }] : []),
    ...(xcodeProbe.available ? [{ name: "xcode", version: xcodeProbe.version }] : []),
  ];
  return sanitizeRuntimeCapabilities({
    clients,
    meta: { available: metaAvailable, source: metaAvailable ? meta.source : null },
    // This node delivers a job's staged input files into its checkout
    // before launch (see LocalWorker in src/node.js), so the capability
    // report always carries `inputFiles: true`.
    inputFiles: true,
    ...(toolNames.length > 0 ? { tools: toolNames } : {}),
    versions,
    container: containerProbe.available,
    nodeReport: {
      contractVersion: NODE_REPORT_CONTRACT_VERSION,
      profile: { version: NODE_PROFILE_VERSION, status: "conforms", reason: null },
      capabilities,
    },
    ...(Object.keys(failures).length > 0 ? { failures } : {}),
  });
}

// Reason templates a capability report may carry. Anything else is
// re-derived generically by the sanitizer, so probe output or a secret
// smuggled into a reason can never be stored or reported.
const REASON_TEMPLATES = [
  /^yes: [A-Z][A-Z0-9_]+ present$/,
  /^yes: signed in( via [a-z][a-z0-9-]*( [a-z][a-z0-9-]*)+)?$/,
  /^yes: muse auth file present$/,
  /^no: binary not found$/,
  /^no: [a-z][a-z0-9-]*( [a-z][a-z0-9-]*)* exited \d+$/,
  /^no: not signed in$/,
  /^no: muse auth file (missing|unusable)$/,
  /^no: auth failed at launch$/,
  /^unknown: probe timed out$/,
  /^unknown: state unknown$/,
  /^unknown: capped until \S+$/,
];

function sanitizeReason(state, rawReason, binary) {
  if (typeof rawReason === "string" && rawReason.length <= 120
    && rawReason.startsWith(`${state}:`)
    && REASON_TEMPLATES.some((re) => re.test(rawReason))) {
    return rawReason;
  }
  if (state === "yes") return "yes: signed in";
  if (state === "unknown") return "unknown: state unknown";
  return binary ? "no: not signed in" : "no: binary not found";
}

// -- measured node capabilities (node report v2, NOT-1832/NOT-1834) ----------
//
// A v2 report carries `{ profile, capabilities }`: the profile states the
// version the node conforms to (or a fixed failure reason), and each
// capability entry `{name, version}` (version may be null) is a measured
// fact. Presence of an entry means offered — but only under a conforming
// profile: a failed profile, a missing/malformed profile, or no report at
// all offers nothing (fail closed on missing facts). The closed name set
// is `os`, `arch`, `container`, `browser`, `xcode`; at most one entry per
// name is meaningful, so a duplicated name (conflicting versions) proves
// nothing and is dropped.

/** Capability names a v2 node report may offer. */
export const MEASURED_CAPABILITY_NAMES = Object.freeze(["os", "arch", "container", "browser", "xcode"]);
const MEASURED_CAPABILITY_NAME_SET = new Set(MEASURED_CAPABILITY_NAMES);
// NODE_PROFILE_FAILURE_REASONS is defined once in ./node-profile.js (the
// leaf module owning the served profile) and re-exported above for the
// measured-capability readers here; do not redefine it.
const NODE_PROFILE_VERSION_RE = /^\d+\.\d+\.\d+$/;
const MEASURED_VERSION_RE = /^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$/;

/**
 * A schema-valid measured capability entry: an object carrying both a
 * closed-vocabulary `name` and a present `version` key whose value is
 * either `null` (offered, version unread — the schema's explicit form)
 * or a safe-shaped version string. A bare string, a missing/non-string/
 * malformed version, or any other shape proves nothing (fail closed).
 * Returns `{ name, version }` or null.
 */
function validMeasuredEntry(entry) {
  if (!isObject(entry) || typeof entry.name !== "string" || !MEASURED_CAPABILITY_NAME_SET.has(entry.name)) return null;
  if (!Object.hasOwn(entry, "version")) return null;
  if (entry.version !== null && (typeof entry.version !== "string" || !MEASURED_VERSION_RE.test(entry.version))) return null;
  return { name: entry.name, version: entry.version };
}

/** The capability name an entry purports to offer, or null if none. */
function measuredEntryName(entry) {
  const name = typeof entry === "string" ? entry : isObject(entry) ? entry.name : null;
  return typeof name === "string" && MEASURED_CAPABILITY_NAME_SET.has(name) ? name : null;
}

/**
 * The sanitized v2 facts (`profile` / `capabilities`) of an arbitrary
 * report-shaped input, or `{}` when it carries neither. Only the closed
 * vocabulary, a well-formed profile (conforming with `reason: null`, or
 * failed with one fixed reason), and version strings of a safe shape
 * survive, never an echoed unsafe string. A duplicated or malformed
 * capability name drops that name. An entry that is not an object with
 * a name and a present, valid (or explicitly null) version never becomes
 * an offered capability: a bare string such as "container" is a claim,
 * not a measured fact.
 */
export function sanitizeMeasuredReportFacts(view) {
  if (!isObject(view)) return {};
  const facts = {};
  const profile = view.profile;
  if (isObject(profile) && typeof profile.version === "string" && NODE_PROFILE_VERSION_RE.test(profile.version)) {
    if (profile.status === "conforms" && profile.reason === null) {
      facts.profile = { version: profile.version, status: "conforms", reason: null };
    } else if (profile.status === "failed" && NODE_PROFILE_FAILURE_REASONS.includes(profile.reason)) {
      facts.profile = { version: profile.version, status: "failed", reason: profile.reason };
    }
  }
  if (Array.isArray(view.capabilities)) {
    const byName = new Map();
    const tainted = new Set();
    for (const entry of view.capabilities) {
      const name = measuredEntryName(entry);
      if (name === null) continue;
      if (tainted.has(name)) continue;
      const valid = validMeasuredEntry(entry);
      if (valid === null) { tainted.add(name); byName.delete(name); continue; }
      if (byName.has(name)) { tainted.add(name); byName.delete(name); continue; }
      byName.set(name, valid);
    }
    if (byName.size > 0) facts.capabilities = [...byName.values()];
  }
  return facts;
}

/**
 * The measured capability names a report-shaped view offers: the entries
 * of a conforming v2 profile only. A failed, missing or malformed profile
 * offers nothing, as does a duplicated (tainted) name — missing facts
 * never imply support. Returns a Set of names (`container`, …).
 */
export function measuredCapabilityNames(view) {
  const offered = new Set();
  if (!isObject(view)) return offered;
  const profile = view.profile;
  if (!isObject(profile) || profile.status !== "conforms" || profile.reason !== null
    || typeof profile.version !== "string" || !NODE_PROFILE_VERSION_RE.test(profile.version)) {
    return offered;
  }
  const seen = new Set();
  const tainted = new Set();
  for (const entry of Array.isArray(view.capabilities) ? view.capabilities : []) {
    const name = measuredEntryName(entry);
    if (name === null) continue;
    if (tainted.has(name)) continue;
    if (validMeasuredEntry(entry) === null) { tainted.add(name); seen.delete(name); continue; }
    if (seen.has(name)) { tainted.add(name); continue; }
    seen.add(name);
  }
  for (const name of seen) if (!tainted.has(name)) offered.add(name);
  return offered;
}

/**
 * Re-derive the safe published capability view from arbitrary input:
 * only booleans, known provider names, allowlisted sign-in states with
 * templated reasons and the Meta source name survive; `available` is
 * recomputed (`binary && auth`) and every other field is dropped, so a
 * credential value smuggled into a report can never be stored, listed
 * or logged. A legacy view without `state` derives it from
 * `available`/`auth`. Returns null for a non-object view.
 */
export function sanitizeRuntimeCapabilities(view) {
  if (!isObject(view)) return null;
  const clients = {};
  for (const runtime of LAUNCH_RUNTIMES) {
    const raw = isObject(view.clients?.[runtime]) ? view.clients[runtime] : {};
    const binary = raw.binary === true;
    const auth = raw.auth === true;
    const providers = [];
    for (const name of [...(Array.isArray(raw.providers) ? raw.providers : []), raw.provider]) {
      if (typeof name === "string" && CAPABILITY_PROVIDER_SET.has(name) && !providers.includes(name)) {
        providers.push(name);
      }
    }
    let state = ["yes", "no", "unknown"].includes(raw.state) ? raw.state : null;
    if (state === null) {
      state = (raw.available === true || auth) && binary ? "yes" : "no";
    }
    if (!binary && state !== "unknown") state = "no";
    // A usage-limit cap is the one numeric field a client view may
    // carry: `cappedUntil` (ms epoch) while the provider quota is
    // exhausted. It survives sanitization verbatim (consumers compare
    // it against their own clock) and forces `available` off, so a
    // capped client offers no capabilities until lifted.
    const cappedUntil = Number.isFinite(raw.cappedUntil) && raw.cappedUntil >= 0 ? raw.cappedUntil : null;
    // Login binding for the cap (NOT-1541): `loginFingerprint` is the
    // client's current per-runtime login hash; `capLogin`/`capNodeId`
    // record the login/node a cap was observed on. Only the one safe
    // hash shape (and a plain node id) survives, so neither field can
    // smuggle a secret into a stored report.
    const loginFingerprint = isLoginFingerprint(raw.loginFingerprint) ? raw.loginFingerprint : null;
    const capLogin = cappedUntil !== null && isLoginFingerprint(raw.capLogin) ? raw.capLogin : null;
    const capNodeId = cappedUntil !== null
      && typeof raw.capNodeId === "string" && /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/.test(raw.capNodeId)
      ? raw.capNodeId
      : null;
    clients[runtime] = {
      binary,
      auth,
      available: binary && auth && cappedUntil === null,
      provider: providers[0] ?? null,
      providers,
      state,
      reason: sanitizeReason(state, raw.reason, binary),
      // Normalized tool version (NOT-1833): only the version token a
      // probe extracted survives; any other string is dropped here, so
      // probe output smuggled into a hand-built report cannot be stored.
      ...(normalizeVersion(raw.version) !== null ? { version: normalizeVersion(raw.version) } : {}),
      ...(cappedUntil !== null ? { cappedUntil } : {}),
      ...(loginFingerprint !== null ? { loginFingerprint } : {}),
      ...(capLogin !== null ? { capLogin } : {}),
      ...(capNodeId !== null ? { capNodeId } : {}),
    };
  }
  const metaRaw = isObject(view.meta) ? view.meta : {};
  const metaAvailable = metaRaw.available === true
    && (metaRaw.source === "env" || metaRaw.source === "muse-auth");
  // Measured node facts (NOT-1833): present only when the input view
  // carries them, so legacy hand-built views keep their exact shape.
  // Every field is re-derived above: versions keep only their token,
  // the v2 report keeps only closed names with per-name version shapes,
  // failures keep only fixed reasons, and `container` falls back to
  // whether the sanitized report offers the capability.
  const toolVersions = sanitizeToolVersions(view.versions);
  const nodeReport = sanitizeNodeReport(view.nodeReport);
  const probeFailures = sanitizeProbeFailures(view.failures);
  const container = typeof view.container === "boolean"
    ? view.container
    : nodeReport !== null
      ? nodeReport.capabilities.some((c) => c.name === "container")
      : undefined;
  return {
    clients,
    meta: {
      available: metaAvailable,
      source: metaAvailable ? metaRaw.source : null,
      provider: metaAvailable ? "meta" : null,
    },
    ember: clients.claude.binary === true && metaAvailable,
    // Input-file delivery (NOT-1456): only an explicit `true` survives
    // sanitization; absent/false reports stay absent so legacy views
    // keep their exact shape.
    ...(view.inputFiles === true ? { inputFiles: true } : {}),
    // Worker MCP tool names (NOT-1820): only known names survive, so a
    // report can advertise `tool:browser` but can never smuggle a
    // command or any other string into the published view.
    ...(Array.isArray(view.tools) && view.tools.some((name) => KNOWN_TOOL_NAME_SET.has(name))
      ? { tools: [...new Set(view.tools.filter((name) => KNOWN_TOOL_NAME_SET.has(name)))] }
      : {}),
    ...(toolVersions !== null ? { versions: toolVersions } : {}),
    ...(container !== undefined ? { container } : {}),
    ...(nodeReport !== null ? { nodeReport } : {}),
    ...(probeFailures !== null ? { failures: probeFailures } : {}),
    // Measured v2 facts (NOT-1834): a well-formed top-level profile and
    // the closed capability entries survive sanitization (duplicated
    // names dropped); anything else is dropped, so a stored report can
    // be judged at claim time without trusting echoed strings. These
    // `profile`/`capabilities` keys are disjoint from the nested
    // `nodeReport` above, so both report shapes survive.
    ...sanitizeMeasuredReportFacts(view),
  };
}

/**
 * Capability strings a launch needs: `runtime:<runtime>` plus, for a
 * Meta-served Ember model, `model:muse-ember-*` and `provider:meta`; for
 * an Anthropic Claude model, `provider:anthropic`; Codex/Cursor launches
 * need their own provider. These are the exact strings discovery
 * advertises back (see `capabilityStringsForView`), so setup, discovery
 * and eligibility cannot drift apart.
 */
export function requiredCapabilitiesForLaunch(runtime, model) {
  if (!RUNTIME_INFO[runtime]) return [];
  const required = [`runtime:${runtime}`];
  if (isMetaClaudeModel(runtime, model)) {
    required.push("model:muse-ember-*", "provider:meta");
  } else if (runtime === "claude") {
    // Every non-Ember Claude launch — including one with no explicit
    // model (the client's default model) — runs on Anthropic auth. A
    // Meta-only node (META_API_KEY but no Anthropic credential) must
    // not satisfy it: the Meta key is never routed into a non-Ember
    // launch, so such a launch would fail at setup for lack of auth.
    required.push("provider:anthropic");
  } else if (runtime === "codex") {
    required.push("provider:openai");
  } else if (runtime === "cursor") {
    required.push("provider:cursor");
  }
  return required;
}

/**
 * Capability strings a job needs, derived from `clientId` and `model`
 * only: after the submit door (src/contract.js) the stored job's runtime
 * is its clientId and its model is its model — runtime and model come
 * from those two v2 fields and nothing else. An Ember model with no
 * runtime implies the Claude runtime.
 */
export function requiredCapabilitiesForJob(job) {
  if (!isObject(job)) return [];
  let runtime = typeof job.clientId === "string" && RUNTIME_INFO[job.clientId.toLowerCase()]
    ? job.clientId.toLowerCase()
    : null;
  const model = typeof job.model === "string" && job.model.length > 0 ? job.model : null;
  if (!runtime && model !== null && META_CLAUDE_MODEL_RE.test(model)) runtime = "claude";
  const required = runtime ? requiredCapabilitiesForLaunch(runtime, model) : [];
  // Job requirements (NOT-1820): `requires: ["tool:browser"]` rides the
  // same capability strings, so a node offering no such tool is skipped.
  if (Array.isArray(job.requires)) {
    for (const entry of job.requires) {
      if (typeof entry === "string" && entry.length > 0 && !required.includes(entry)) required.push(entry);
    }
  }
  return required;
}

function clientViewAvailable(client) {
  if (!isObject(client)) return false;
  return client.available === true || (client.binary === true && client.auth === true);
}

/**
 * The active usage-limit cap on one client view entry at `now` (ms
 * epoch or a clock function): its `cappedUntil` while that reset is
 * still in the future, else null (no cap, or a cap whose reset has
 * been reached — the client is usable again).
 */
export function activeCappedUntil(client, now = Date.now()) {
  if (!isObject(client)) return null;
  const resetAt = client.cappedUntil;
  if (!Number.isFinite(resetAt) || resetAt < 0) return null;
  const at = typeof now === "function" ? now() : now;
  if (!Number.isFinite(at)) return null;
  return resetAt > at ? resetAt : null;
}

/**
 * Whether a client view's cap belongs to the login the same view now
 * reports (NOT-1541): a `capLogin` that differs from the client's
 * current `loginFingerprint` is a cap from a previous login and no
 * longer applies. Either side unreadable keeps today's behavior.
 */
export function clientCapApplies(client) {
  if (!isObject(client)) return false;
  if (isLoginFingerprint(client.capLogin) && isLoginFingerprint(client.loginFingerprint)
    && client.capLogin !== client.loginFingerprint) return false;
  return true;
}

/**
 * The capability strings a published view offers: `runtime:<r>` per
 * available client, `provider:<p>` per usable provider, and
 * `model:muse-ember-*` when the Claude binary is present and Meta is
 * usable (either source). Read tolerantly: a hand-built view with only
 * `available: true` per client still advertises its runtime.
 */
export function capabilityStringsForView(view, { now = Date.now } = {}) {
  const offered = new Set();
  if (!isObject(view)) return offered;
  const metaAvailable = view.meta?.available === true || view.meta?.source === "env" || view.meta?.source === "muse-auth";
  for (const runtime of LAUNCH_RUNTIMES) {
    const client = view.clients?.[runtime];
    if (!clientViewAvailable(client)) continue;
    // A client inside its usage-limit window offers nothing, whatever
    // its stored availability says; the cap lifts at the reset time.
    // A cap recorded on a previous login (`capLogin` != the client's
    // current fingerprint) no longer applies (NOT-1541).
    if (activeCappedUntil(client, now) !== null && clientCapApplies(client)) continue;
    offered.add(`runtime:${runtime}`);
    const providers = [...(Array.isArray(client.providers) ? client.providers : []), client.provider];
    for (const name of providers) {
      if (typeof name === "string" && CAPABILITY_PROVIDER_SET.has(name)) offered.add(`provider:${name}`);
    }
  }
  if (metaAvailable) offered.add("provider:meta");
  // Worker MCP tools (NOT-1820): `tools: ["browser"]` advertises
  // `tool:browser`; a hand-built view carrying the capability string
  // itself (`"tool:browser"`) reads the same way.
  for (const tool of Array.isArray(view.tools) ? view.tools : []) {
    if (!isNonEmptyString(tool)) continue;
    if (tool.startsWith("tool:")) offered.add(tool);
    else if (KNOWN_TOOL_NAME_SET.has(tool)) offered.add(`tool:${tool}`);
  }
  // Measured v2 capabilities (NOT-1834): a conforming profile's entries
  // are offered under their plain names; the measured `browser` capability
  // also offers the preserved `tool:browser` requirement string. A failed
  // or missing profile offers nothing here (fail closed).
  for (const name of measuredCapabilityNames(view)) {
    offered.add(name);
    if (name === "browser") offered.add(BROWSER_TOOL_CAPABILITY);
  }
  const claude = view.clients?.claude;
  if (view.ember === true || (claude?.binary === true && metaAvailable)) {
    offered.add("runtime:claude");
    offered.add("model:muse-ember-*");
    offered.add("provider:meta");
  }
  return offered;
}

function capabilitySatisfied(offered, required) {
  if (offered.has(required)) return true;
  // Wildcard patterns (`model:muse-ember-*`) match by prefix, either way.
  for (const candidate of offered) {
    if (candidate.endsWith("*") && required.startsWith(candidate.slice(0, -1))) return true;
    if (required.endsWith("*") && candidate.startsWith(required.slice(0, -1))) return true;
  }
  return false;
}

/** Whether every required capability string is offered (wildcard-aware). */
export function capabilitiesSatisfy(offered, required) {
  const have = offered instanceof Set ? offered : new Set(offered ?? []);
  return (required ?? []).every((cap) => capabilitySatisfied(have, cap));
}

/** The required capabilities not offered (wildcard-aware), in order. */
export function missingCapabilities(offered, required) {
  const have = offered instanceof Set ? offered : new Set(offered ?? []);
  return (required ?? []).filter((cap) => !capabilitySatisfied(have, cap));
}

/**
 * Setup check shared with discovery: discover this node's capabilities
 * and report which of a launch's required capabilities are missing.
 * `{ ok, missing, required, capabilities }` — `capabilities` is the safe
 * published view (booleans/provider names only).
 */
export function checkLaunchCapability(runtime, model, options = {}) {
  const capabilities = discoverLocalCapabilities(options);
  const required = requiredCapabilitiesForLaunch(runtime, model);
  const missing = missingCapabilities(capabilityStringsForView(capabilities), required);
  return { ok: missing.length === 0, missing, required, capabilities };
}

/** Alias for discoverLocalCapabilities (node-discovery wording). */
export const discoverNodeCapabilities = discoverLocalCapabilities;


function applyMetaClaudeRoute(env, spec, parentEnv) {
  const key = parentEnv?.[META_API_KEY_ENV]?.trim();
  if (!key) {
    fail([
      `claude model ${spec.model} is served by Meta and this node has no Meta API key ` +
        `(set ${META_API_KEY_ENV} for the node or log in with Muse: ~/.config/muse/auth.json providers.meta.api_key)`,
    ]);
  }
  if (!isNonEmptyString(spec?.scratchDir)) {
    fail([`claude model ${spec.model} is served by Meta and needs a scratchDir for its isolated Claude config`]);
  }
  // Never route a Meta session through the operator's Anthropic login.
  for (const authKey of RUNTIME_INFO.claude.authEnv) delete env[authKey];
  Object.assign(env, {
    ANTHROPIC_BASE_URL: META_CLAUDE_BASE_URL,
    ANTHROPIC_AUTH_TOKEN: key,
    ANTHROPIC_MODEL: spec.model,
    ANTHROPIC_DEFAULT_OPUS_MODEL: spec.model,
    ANTHROPIC_DEFAULT_SONNET_MODEL: spec.model,
    ANTHROPIC_DEFAULT_HAIKU_MODEL: spec.model,
    CLAUDE_CODE_SUBAGENT_MODEL: spec.model,
    CLAUDE_CONFIG_DIR: join(spec.scratchDir, META_CLAUDE_CONFIG_SUBDIR),
  });
}

/**
 * Construct the explicit child environment for a launch. Only allowlisted
 * parent variables, the runtime's own auth variables, validated spec.env
 * additions, the scratch TMPDIR and the Deck binding are present. A Claude
 * launch on a Meta-served model is routed to Meta instead (see above).
 */
export function buildChildEnv(runtime, spec, parentEnv = process.env) {
  if (!RUNTIME_INFO[runtime]) fail([`unsupported runtime: ${JSON.stringify(runtime ?? null)}`]);
  const env = {};
  for (const key of [...BASE_ENV_ALLOWLIST, ...RUNTIME_INFO[runtime].authEnv]) {
    if (isNonEmptyString(parentEnv?.[key])) env[key] = parentEnv[key];
  }
  if (runtime === "claude") {
    const claudeConfigDir = nodeClaudeConfigDir(parentEnv);
    if (claudeConfigDir) env.CLAUDE_CONFIG_DIR = claudeConfigDir;
  }
  for (const [key, value] of Object.entries(spec?.env ?? {})) {
    if (RESERVED_ENV_KEYS.has(key)) fail([`env.${key} is reserved for the launch binding`]);
    if (DENIED_ENV_RE.test(key)) fail([`env.${key} is a secret-shaped name and must not be set explicitly`]);
    if (typeof value !== "string") fail([`env.${key} must be a string`]);
    env[key] = value;
  }
  if (isMetaClaudeModel(runtime, spec?.model)) applyMetaClaudeRoute(env, spec, parentEnv);
  if (isNonEmptyString(spec?.scratchDir)) env.TMPDIR = spec.scratchDir;
  if (isNonEmptyString(spec?.workspaceRoot)) env.AGENT_DECK_WORKSPACE_ROOT = spec.workspaceRoot;
  const deck = spec?.deck ?? {};
  if (isNonEmptyString(deck.url)) env.AGENT_DECK_URL = deck.url;
  const deckId = spec?.deckId ?? deck.deckId;
  if (isNonEmptyString(deckId)) env.AGENT_DECK_ID = deckId;
  if (isNonEmptyString(deck.runToken)) env.AGENT_DECK_RUN_TOKEN = deck.runToken;
  if (isNonEmptyString(spec?.grantRef)) env.AGENT_RUN_GRANT_REF = spec.grantRef;
  // The authoritative job id for every runtime, fresh and resumed alike.
  // Set only from the spec's jobId — never copied from the parent env and
  // never settable via spec.env (reserved above) — so a stale or spoofed
  // parent value cannot win.
  if (isNonEmptyString(spec?.jobId)) env.AGENT_RUNNER_JOB_ID = spec.jobId;
  return env;
}

// -- launch spec validation / normalization ----------------------------------

const SPEC_KEYS = new Set([
  "runtime", "prompt", "mode", "model", "resumeId", "sandbox",
  "scratchDir", "pins", "extraMcpServers", "deck", "deckId", "grantRef", "jobId",
  "workspaceRoot", "cwd", "binary", "env", "commitEdits", "denyDeckMutation",
]);
const PIN_KEYS = new Set(["effort", "profile"]);
const MCP_SERVER_KEYS = new Set(["name", "command", "args", "url", "headers", "env", "tools"]);
const MCP_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;
const ENV_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
const TOML_BARE_KEY_RE = /^[A-Za-z0-9_-]+$/;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function checkHttpUrl(value, label) {
  let url;
  try {
    url = new URL(value);
  } catch {
    fail([`${label} must be a valid http(s) URL`]);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    fail([`${label} must be a valid http(s) URL`]);
  }
  return value;
}

/**
 * The child-env variable a Codex HTTP header value maps to via
 * `env_http_headers`, or null when it cannot be sent without a literal:
 * a whole-value `${VAR}` template maps to VAR, and the two Deck scope
 * headers map to AGENT_DECK_ID / AGENT_DECK_WORKSPACE_ROOT when their
 * literal is exactly this job's binding value. (An Authorization Bearer
 * template is handled separately via `bearer_token_env_var`.)
 */
function codexEnvHeaderVar(key, value, bindingEnv) {
  const wholeTemplate = /^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$/.exec(value);
  if (wholeTemplate) return wholeTemplate[1];
  if (key.toLowerCase() === "x-agent-deck-deck-id" && isNonEmptyString(bindingEnv?.AGENT_DECK_ID) && value === bindingEnv.AGENT_DECK_ID) {
    return "AGENT_DECK_ID";
  }
  if (key.toLowerCase() === "x-agent-deck-workspace" && isNonEmptyString(bindingEnv?.AGENT_DECK_WORKSPACE_ROOT) && value === bindingEnv.AGENT_DECK_WORKSPACE_ROOT) {
    return "AGENT_DECK_WORKSPACE_ROOT";
  }
  return null;
}

function normalizeMcpServers(spec, runtime, parentEnv, bindingEnv, deniedValues) {
  const raw = spec.extraMcpServers ?? [];
  if (!Array.isArray(raw)) fail(["extraMcpServers must be an array"]);
  const deckServerName = spec.deck?.mcpServerName ?? "agent-deck";
  const seen = new Set();
  return raw.map((server, index) => {
    const label = `extraMcpServers[${index}]`;
    if (!isObject(server)) fail([`${label} must be an object`]);
    for (const key of Object.keys(server)) {
      if (!MCP_SERVER_KEYS.has(key)) fail([`${label}.${key} is not a supported MCP server field`]);
    }
    if (!isNonEmptyString(server.name) || !MCP_NAME_RE.test(server.name)) {
      fail([`${label}.name must match ${MCP_NAME_RE}`]);
    }
    if (seen.has(server.name)) fail([`${label}.name duplicates MCP server ${server.name}`]);
    seen.add(server.name);
    const hasCommand = server.command !== undefined;
    const hasUrl = server.url !== undefined;
    if (hasCommand === hasUrl) fail([`${label} must set exactly one of command or url`]);

    const env = {};
    for (const [key, value] of Object.entries(server.env ?? {})) {
      if (!ENV_NAME_RE.test(key)) fail([`${label}.env.${key} is not a valid environment name`]);
      if (DENIED_ENV_RE.test(key)) fail([`${label}.env.${key} is a secret-shaped name and must not be set explicitly`]);
      if (typeof value !== "string") fail([`${label}.env.${key} must be a string`]);
      const ref = /^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$/.exec(value);
      if (ref) {
        const name = ref[1];
        if (name in bindingEnv) {
          env[key] = bindingEnv[name];
        } else if (
          [...BASE_ENV_ALLOWLIST, ...RUNTIME_INFO[runtime].authEnv].includes(name) &&
          isNonEmptyString(parentEnv?.[name])
        ) {
          env[key] = parentEnv[name];
        } else {
          fail([`${label}.env.${key} references ${name}, which is not an allowlisted variable`]);
        }
      } else {
        assertNoDeniedValues(`${label}.env.${key}`, value, deniedValues);
        env[key] = value;
      }
    }
    if (server.name === deckServerName) Object.assign(env, bindingEnv);

    const normalized = { name: server.name };
    if (hasCommand) {
      if (!isNonEmptyString(server.command) || /\s/.test(server.command)) {
        fail([`${label}.command must be a single executable token without whitespace`]);
      }
      if (server.args !== undefined && (!Array.isArray(server.args) || server.args.some((a) => typeof a !== "string"))) {
        fail([`${label}.args must be an array of strings`]);
      }
      normalized.command = server.command;
      normalized.args = [...(server.args ?? [])];
    } else {
      checkHttpUrl(server.url, `${label}.url`);
      normalized.url = server.url;
    }
    if (server.headers !== undefined) {
      if (!isObject(server.headers)) fail([`${label}.headers must be an object`]);
      normalized.headers = {};
      for (const [key, value] of Object.entries(server.headers)) {
        if (typeof value !== "string") fail([`${label}.headers.${key} must be a string`]);
        // Header values may carry ${VAR} env templates (the node Deck
        // HTTP bearer is `Bearer ${AGENT_DECK_RUN_TOKEN}`): the template —
        // never the token itself — lands in argv/config, and the runtime
        // expands it from the child env. Each referenced variable must be
        // a binding variable (present for this launch) or an allowlisted
        // parent variable; literal segments are still denied-value checked.
        const templates = [...value.matchAll(/\$\{([A-Za-z_][A-Za-z0-9_]*)\}/g)];
        if (templates.length > 0) {
          for (const match of templates) {
            const name = match[1];
            if (name in bindingEnv) continue;
            if (
              [...BASE_ENV_ALLOWLIST, ...RUNTIME_INFO[runtime].authEnv].includes(name) &&
              isNonEmptyString(parentEnv?.[name])
            ) {
              continue;
            }
            fail([`${label}.headers.${key} references ${name}, which is not an allowlisted variable`]);
          }
          assertNoDeniedValues(`${label}.headers.${key}`, value.replace(/\$\{[^}]+\}/g, ""), deniedValues);
        } else {
          assertNoDeniedValues(`${label}.headers.${key}`, value, deniedValues);
        }
        normalized.headers[key] = value;
      }
      if (runtime === "codex" && Object.keys(normalized.headers).length > 0) {
        // Codex has no per-invocation header flag, but streamable HTTP
        // servers take `bearer_token_env_var` (an Authorization Bearer env
        // template — the token stays in the child env, out of argv) and
        // `env_http_headers` (header name -> child-env variable name: a
        // whole-value `${VAR}` template, and the Deck scope headers whose
        // literal is exactly this job's deck/workspace binding). Anything
        // else cannot be sent without embedding a literal in argv.
        for (const [key, value] of Object.entries(normalized.headers)) {
          const isBearerTemplate = key.toLowerCase() === "authorization"
            && /^Bearer \$\{([A-Za-z_][A-Za-z0-9_]*)\}$/.test(value);
          if (!isBearerTemplate && codexEnvHeaderVar(key, value, bindingEnv) === null) {
            fail([`${label}.headers.${key} is unsupported for codex (only an Authorization Bearer env template maps to bearer_token_env_var and whole-value env templates or the job's Deck scope values map to env_http_headers; other literal header values would enter argv)`]);
          }
        }
      }
    }
    if (Object.keys(env).length > 0) {
      if (runtime === "codex") {
        for (const key of Object.keys(env)) {
          if (!TOML_BARE_KEY_RE.test(key)) fail([`${label}.env.${key} is not a valid codex config key`]);
        }
      }
      normalized.env = env;
    }
    // Per-server tool declaration (worker MCP servers, NOT-1820): kept on
    // the normalized entry so the runtime argv builders can turn an edit
    // job's declared tools into permissions, but stripped from every
    // client MCP config by canonicalMcpServer (not a client config key).
    if (server.tools !== undefined) {
      if (!isObject(server.tools)) fail([`${label}.tools must be an object ({edit, readonly})`]);
      const tools = {};
      for (const mode of ["edit", "readonly"]) {
        const list = server.tools[mode];
        if (list === undefined) { tools[mode] = []; continue; }
        if (!Array.isArray(list) || list.some((t) => typeof t !== "string" || !MCP_NAME_RE.test(t))) {
          fail([`${label}.tools.${mode} must be an array of tool names`]);
        }
        tools[mode] = [...new Set(list)];
      }
      normalized.tools = tools;
    }
    return normalized;
  });
}

function normalizeSpec(spec, parentEnv) {
  if (!isObject(spec)) fail(["launch spec must be an object"]);
  for (const key of Object.keys(spec)) {
    if (!SPEC_KEYS.has(key)) fail([`unsupported launch spec field: ${key}`]);
  }
  const runtime = spec.runtime;
  if (!RUNTIME_INFO[runtime]) {
    fail([`unsupported runtime: ${JSON.stringify(runtime ?? null)} (expected one of ${LAUNCH_RUNTIMES.join(", ")})`]);
  }
  if (!isNonEmptyString(spec.prompt)) fail(["prompt must be a non-empty string"]);
  const mode = spec.mode ?? "readonly";
  if (!JOB_MODES.includes(mode)) fail([`mode must be one of ${JOB_MODES.join(", ")}`]);
  if (!isNonEmptyString(spec.workspaceRoot)) fail(["workspaceRoot must be a non-empty string"]);
  if (spec.commitEdits !== undefined && (typeof spec.commitEdits !== "boolean" || (spec.commitEdits && mode !== "edit"))) {
    fail(["commitEdits must be boolean and requires edit mode when enabled"]);
  }
  if (spec.cwd !== undefined && !isNonEmptyString(spec.cwd)) fail(["cwd must be a non-empty string when present"]);
  if (spec.model !== undefined && !isNonEmptyString(spec.model)) fail(["model must be a non-empty string when present"]);
  if (spec.scratchDir !== undefined && !isNonEmptyString(spec.scratchDir)) fail(["scratchDir must be a non-empty string when present"]);
  if (spec.binary !== undefined && (!isNonEmptyString(spec.binary) || /\s/.test(spec.binary))) {
    fail(["binary must be a single executable token without whitespace"]);
  }
  if (spec.deckId !== undefined && !isNonEmptyString(spec.deckId)) fail(["deckId must be a non-empty string when present"]);
  if (spec.grantRef !== undefined && !isNonEmptyString(spec.grantRef)) fail(["grantRef must be a non-empty string when present"]);
  if (spec.jobId !== undefined && !isNonEmptyString(spec.jobId)) fail(["jobId must be a non-empty string when present"]);

  const resumeId = spec.resumeId ?? null;
  if (resumeId !== null && !isNonEmptyString(resumeId)) fail(["resumeId must be a non-empty string when present"]);

  const sandboxExplicit = spec.sandbox !== undefined;
  const sandbox = spec.sandbox ?? (mode === "readonly" ? "read-only" : "workspace-write");
  if (!SANDBOX_MODES.includes(sandbox)) fail([`sandbox must be one of ${SANDBOX_MODES.join(", ")}`]);
  if (mode === "readonly" && sandbox !== "read-only") {
    fail([`readonly mode requires sandbox read-only, got ${sandbox}`]);
  }
  if (mode === "edit" && sandbox === "read-only") {
    fail(["edit mode requires sandbox workspace-write or danger-full-access, got read-only"]);
  }
  if (runtime === "claude" && sandbox === "danger-full-access") {
    fail(["claude has no danger-full-access sandbox equivalent (--dangerously-skip-permissions is a permission bypass, not a sandbox)"]);
  }
  if (runtime === "muse" && resumeId !== null && !UUID_RE.test(resumeId)) {
    fail(["muse resumeId must be a session UUID (muse exec --session-id takes a UUID)"]);
  }
  if (runtime === "codex" && resumeId !== null) {
    if (mode === "readonly") fail(["codex exec resume cannot enforce a read-only sandbox (it inherits the resumed session sandbox); a readonly resume is unsupported"]);
    if (sandboxExplicit) fail(["codex exec resume inherits the sandbox of the resumed session; an explicit sandbox override is unsupported"]);
    // codex exec resume has no --add-dir, but the scratch dir is still bound
    // as TMPDIR (launchEnv), and Codex's workspace-write sandbox keeps
    // $TMPDIR writable. The Runner node passes a scratchDir on every launch,
    // so refusing the pair failed every codex resume at run setup.
  }

  const pins = spec.pins ?? {};
  if (!isObject(pins)) fail(["pins must be an object"]);
  for (const key of Object.keys(pins)) {
    if (!PIN_KEYS.has(key)) fail([`unsupported pin: ${key}`]);
  }
  if (pins.effort !== undefined && !isNonEmptyString(pins.effort)) fail(["pins.effort must be a non-empty string when present"]);
  if (pins.profile !== undefined && !isNonEmptyString(pins.profile)) fail(["pins.profile must be a non-empty string when present"]);
  const info = RUNTIME_INFO[runtime];
  if (pins.effort !== undefined) {
    if (info.efforts === null) fail([`${runtime} has no effort flag; pins.effort is unsupported (encode effort in the model string)`]);
    if (!info.efforts.includes(pins.effort)) fail([`pins.effort ${pins.effort} is not valid for ${runtime} (expected one of ${info.efforts.join(", ")})`]);
  }
  if (pins.profile !== undefined && !info.profile) fail([`${runtime} has no profile flag; pins.profile is unsupported`]);
  if (runtime === "codex" && resumeId !== null && pins.profile !== undefined) {
    fail(["codex exec resume has no --profile flag; pins.profile is unsupported with a resumed session"]);
  }

  const deck = spec.deck ?? null;
  if (deck !== null) {
    if (!isObject(deck)) fail(["deck must be an object"]);
    for (const key of Object.keys(deck)) {
      if (!["url", "deckId", "runToken", "mcpServerName"].includes(key)) fail([`unsupported deck field: ${key}`]);
    }
    if (!isNonEmptyString(deck.url)) fail(["deck.url must be a non-empty string when deck binding is present"]);
    checkHttpUrl(deck.url, "deck.url");
    if (deck.deckId !== undefined && !isNonEmptyString(deck.deckId)) fail(["deck.deckId must be a non-empty string when present"]);
    if (deck.runToken !== undefined && !isNonEmptyString(deck.runToken)) fail(["deck.runToken must be a non-empty string when present"]);
    if (deck.mcpServerName !== undefined && !MCP_NAME_RE.test(deck.mcpServerName ?? "")) {
      fail([`deck.mcpServerName must match ${MCP_NAME_RE}`]);
    }
  }
  const resolvedDeckId = spec.deckId ?? deck?.deckId ?? null;

  const deniedValues = deniedParentValues(runtime, parentEnv);
  if (spec.env !== undefined) {
    if (!isObject(spec.env)) fail(["env must be an object"]);
    for (const [key, value] of Object.entries(spec.env)) {
      if (RESERVED_ENV_KEYS.has(key)) fail([`env.${key} is reserved for the launch binding`]);
      if (!ENV_NAME_RE.test(key)) fail([`env.${key} is not a valid environment name`]);
      if (DENIED_ENV_RE.test(key)) fail([`env.${key} is a secret-shaped name and must not be set explicitly`]);
      if (typeof value !== "string") fail([`env.${key} must be a string`]);
      assertNoDeniedValues(`env.${key}`, value, deniedValues);
    }
  }

  const bindingEnv = { AGENT_DECK_WORKSPACE_ROOT: spec.workspaceRoot };
  if (deck?.url) bindingEnv.AGENT_DECK_URL = deck.url;
  if (resolvedDeckId) bindingEnv.AGENT_DECK_ID = resolvedDeckId;
  if (deck?.runToken) bindingEnv.AGENT_DECK_RUN_TOKEN = deck.runToken;
  if (spec.grantRef) bindingEnv.AGENT_RUN_GRANT_REF = spec.grantRef;

  const extraMcpServers = normalizeMcpServers(spec, runtime, parentEnv, bindingEnv, deniedValues);
  // Claude's MCP config is passed by file path, never serialized into
  // argv: the inline JSON would put the config's headers (the Deck
  // `Authorization` bearer template or a literal bearer) and any stdio
  // server env (run token included) into the process arguments, visible
  // to every local process listing. The file lives in the private
  // per-job scratch dir, so a Claude launch with MCP servers needs one.
  if (runtime === "claude" && extraMcpServers.length > 0 && !isNonEmptyString(spec.scratchDir)) {
    fail(["claude launches with MCP servers need a scratchDir for the private file-backed --mcp-config"]);
  }

  return {
    runtime,
    prompt: spec.prompt,
    mode,
    model: spec.model ?? null,
    resumeId,
    sandbox,
    sandboxExplicit,
    scratchDir: spec.scratchDir ?? null,
    jobDeckId: spec.deckId,
    pins: { effort: pins.effort ?? null, profile: pins.profile ?? null },
    deck: {
      url: deck?.url ?? null,
      deckId: resolvedDeckId,
      runToken: deck?.runToken ?? null,
      mcpServerName: deck?.mcpServerName ?? "agent-deck",
    },
    grantRef: spec.grantRef ?? null,
    jobId: spec.jobId ?? null,
    workspaceRoot: spec.workspaceRoot,
    denyDeckMutation: spec.denyDeckMutation === true,
    cwd: spec.cwd ?? spec.workspaceRoot,
    binary: spec.binary ?? info.binary,
    env: spec.env ?? {},
    extraMcpServers,
    bindingEnv,
    deniedValues,
  };
}

/** Non-throwing spec validation: `{ ok, errors }` in the protocol style. */
export function validateLaunchSpec(spec, { parentEnv = process.env } = {}) {
  try {
    normalizeSpec(spec, parentEnv);
    return { ok: true, errors: [] };
  } catch (error) {
    return { ok: false, errors: [error instanceof Error ? error.message : String(error)] };
  }
}

// -- per-runtime argv builders -------------------------------------------------
//
// Flag choices follow each CLI's --help. Readonly never emits an
// edit-enabling flag: no --dangerously-skip-permissions / bypassPermissions
// (Claude), no workspace-write/danger sandbox (Codex), no --force/--yolo
// (Cursor), no --yolo/--disable-sandbox/--disable-approval (Muse).

function canonicalMcpServer(server) {
  if (server.command !== undefined) {
    const out = { command: server.command };
    if (server.args?.length) out.args = [...server.args];
    if (server.env && Object.keys(server.env).length) out.env = { ...server.env };
    return out;
  }
  const out = { url: server.url };
  if (server.headers && Object.keys(server.headers).length) out.headers = { ...server.headers };
  return out;
}

function mcpConfigOf(servers) {
  if (servers.length === 0) return null;
  return { mcpServers: Object.fromEntries(servers.map((s) => [s.name, canonicalMcpServer(s)])) };
}

const tomlString = (value) => JSON.stringify(value);

/**
 * The node's single Deck MCP server for every runtime. The
 * scope headers are sent whenever the job names a deck or a workspace
 * — omitting them would silently bind the client to the node's
 * inherited default deck. Values are child-env templates
 * (`${AGENT_DECK_ID}` / `${AGENT_DECK_WORKSPACE_ROOT}`, expanded from
 * the job binding env), never literals. This entry carries no
 * Authorization/admin header; a node with a standing Deck grant adds
 * the `Bearer ${AGENT_DECK_RUN_TOKEN}` template (src/service.js). Accepts either
 * `(url, deckId, workspaceRoot)` or `(url, { deckId, workspaceRoot })`
 * (also tolerating a node skill context `{ deckId, workspaceRoot, job }`).
 */
export function localDeckMcpServer(url, deckIdOrCtx, workspaceRootArg) {
  const ctx = isObject(deckIdOrCtx) ? deckIdOrCtx : null;
  const deckId = ctx ? (ctx.deckId ?? ctx.job?.deckId) : deckIdOrCtx;
  const workspaceRoot = ctx ? ctx.workspaceRoot : workspaceRootArg;
  const headers = {};
  if (isNonEmptyString(deckId)) headers["x-agent-deck-deck-id"] = "${AGENT_DECK_ID}";
  if (isNonEmptyString(workspaceRoot)) headers["x-agent-deck-workspace"] = "${AGENT_DECK_WORKSPACE_ROOT}";
  return {
    name: "agent-deck", url,
    ...(Object.keys(headers).length > 0 ? { headers } : {}),
  };
}

/** Back-compatible alias: the local binding is no longer Claude-only. */
export function localClaudeDeckServer(url, deckId, workspaceRoot) {
  return localDeckMcpServer(url, deckId, workspaceRoot);
}

/**
 * Tool names to pre-approve for the browser MCP server on an edit launch:
 * exactly the pilot six, and only when the server carries the exact
 * browser contract (six edit tools, empty readonly — see
 * `isValidBrowserTools`); a hand-built server with no `tools` declaration
 * at all keeps the pilot-six default. A declared list naming any other
 * (or fewer) tools grants nothing — the declaration never widens the
 * grant. Readonly launches (and launches with no browser server) get none.
 */
export function browserEditToolsOf(servers, mode) {
  if (mode !== "edit" || !Array.isArray(servers)) return [];
  const browser = servers.find((server) => server?.name === BROWSER_MCP_SERVER_NAME);
  if (!browser) return [];
  if (browser.tools === undefined) return [...BROWSER_EDIT_TOOLS];
  return isValidBrowserTools(browser.tools) ? [...BROWSER_EDIT_TOOLS] : [];
}

function codexMcpArgs(n) {
  const { extraMcpServers: servers, deck, bindingEnv } = n;
  const args = [];
  const deckServer = servers.find((entry) => entry.name === deck.mcpServerName);
  const emittedDeckHeaders = new Set();
  for (const server of servers) {
    const base = `mcp_servers.${server.name}`;
    if (server.command !== undefined) {
      args.push("-c", `${base}.command=${tomlString(server.command)}`);
      if (server.args?.length) args.push("-c", `${base}.args=${JSON.stringify(server.args)}`);
      for (const key of Object.keys(server.env ?? {}).sort()) {
        args.push("-c", `${base}.env.${key}=${tomlString(server.env[key])}`);
      }
    } else {
      args.push("-c", `${base}.url=${tomlString(server.url)}`);
      for (const [key, value] of Object.entries(server.headers ?? {})) {
        // Streamable HTTP bearer: Codex reads the token from the named
        // child-env variable, so the template's variable name — never the
        // token — is the only credential material in argv.
        const bearerTemplate = key.toLowerCase() === "authorization"
          ? /^Bearer \$\{([A-Za-z_][A-Za-z0-9_]*)\}$/.exec(value)
          : null;
        if (bearerTemplate) {
          args.push("-c", `${base}.bearer_token_env_var=${tomlString(bearerTemplate[1])}`);
          continue;
        }
        // Every other header travels as an env_var header: Codex does not
        // forward the child env to HTTP MCP servers automatically, and
        // `env_http_headers` names the variable to take the value from.
        const envVar = codexEnvHeaderVar(key, value, bindingEnv);
        if (envVar === null) {
          fail([`mcp_servers.${server.name}.headers.${key} cannot be sent to codex without embedding a literal header value in argv`]);
        }
        args.push("-c", `${base}.env_http_headers.${key}=${tomlString(envVar)}`);
        if (server.name === deck.mcpServerName) emittedDeckHeaders.add(key.toLowerCase());
      }
    }
  }
  // Headless reviewers cannot answer MCP prompts. Nodes may have no
  // Codex user config, so pin just the bootstrap reads on the job's
  // explicit HTTP Deck server. Leave inherited servers and writes alone.
  if (n.mode === "readonly" && isNonEmptyString(deck.deckId) && deckServer?.url) {
    for (const tool of ["get_bound_deck", "get_session_context", "get_playbook"]) {
      args.push("-c", `mcp_servers.${deckServer.name}.tools.${tool}.approval_mode="approve"`);
    }
  }
  // Browser tools (NOT-1820): an edit launch carrying the browser server
  // pre-approves exactly its edit tools; readonly gets no pins at all.
  for (const tool of browserEditToolsOf(servers, n.mode)) {
    args.push("-c", `mcp_servers.${BROWSER_MCP_SERVER_NAME}.tools.${tool}.approval_mode="approve"`);
  }
  // Inherited-config case: no Deck server entry in the launch config (or
  // one without scope headers) but Codex still resolves `agent-deck` from
  // its own config. Bind it to this job exactly as an explicit entry
  // would — deck header and workspace header included — instead of
  // inheriting the node's default deck. Stdio Deck servers already
  // receive the binding env, so they need no headers.
  if (isNonEmptyString(deck.deckId) && !deckServer?.command) {
    if (!emittedDeckHeaders.has("x-agent-deck-deck-id")) {
      args.push("-c", `mcp_servers.${deck.mcpServerName}.env_http_headers.x-agent-deck-deck-id="AGENT_DECK_ID"`);
    }
    if (!emittedDeckHeaders.has("x-agent-deck-workspace")) {
      args.push("-c", `mcp_servers.${deck.mcpServerName}.env_http_headers.x-agent-deck-workspace="AGENT_DECK_WORKSPACE_ROOT"`);
    }
  }
  return args;
}

/** File name of Claude's materialized MCP config inside the job scratch dir. */
const CLAUDE_MCP_CONFIG_FILE = "claude-mcp-config.json";

function claudeMcpConfigFilePath(scratchDir) {
  return join(scratchDir, CLAUDE_MCP_CONFIG_FILE);
}

const CLAUDE_EDIT_TOOLS = "Read,Write,Edit,Glob,Grep,Bash,Skill";
const CLAUDE_READONLY_TOOLS = "Read,Glob,Grep,Skill";
// Readonly Claude gets Bash for read-only git only: reviewers must run
// `git diff --no-ext-diff --no-textconv -M <base> <head>` and similar
// checks. dontAsk denies every Bash command not pre-approved below, and
// the pre-approval is exactly these nine read-only git prefixes — no
// `git commit`, push, checkout, or any other mutating command.
const CLAUDE_READONLY_GIT_PREFIXES = Object.freeze([
  "status", "rev-parse", "merge-base", "diff", "show", "log", "cat-file", "ls-files", "blame",
]);
const CLAUDE_READONLY_BUILTINS = "Read,Glob,Grep,Skill,Bash";
const CLAUDE_READONLY_GIT = CLAUDE_READONLY_GIT_PREFIXES.map((sub) => `Bash(git ${sub}:*)`).join(",");
const CLAUDE_DECK_READ = ["bind_workspace", "get_playbook", "get_bound_deck", "list_service_tools", "get_session_context"]
  .map(tool => "mcp__agent-deck__" + tool).join(",");
const CLAUDE_DECK_CALL = "mcp__agent-deck__call_service_tool";

function argsForClaude(n) {
  const args = ["--print", "--output-format", "stream-json", "--verbose"];
  if (n.model) args.push("--model", n.model);
  if (n.resumeId) args.push("--resume", n.resumeId);
  if (n.pins.effort) args.push("--effort", n.pins.effort);
  if (n.mode === "readonly") {
    // Not plan mode: plan mode refuses every MCP call ("Cannot call
    // mcp__agent-deck__get_bound_deck while in plan mode"), so a readonly
    // reviewer could never do its mandatory Agent Deck bootstrap. Instead the
    // write built-ins are absent from --tools (hard availability), dontAsk
    // denies anything not pre-approved, and only the Deck read tools are
    // pre-approved over MCP. Same policy as Dealer's local read-only Claude
    // session (agent-dealer coordinator/args.ts).
    args.push("--permission-mode", "dontAsk");
    args.push("--tools", CLAUDE_READONLY_BUILTINS, "--allowedTools", CLAUDE_READONLY_TOOLS + "," + CLAUDE_READONLY_GIT + "," + CLAUDE_DECK_READ);
    args.push("--disallowedTools", "Edit,Write,NotebookEdit,mcp__agent-deck__call_service_tool");
  } else {
    args.push("--permission-mode", "acceptEdits");
    // Ember has an isolated config. Grant the same tools even without user settings.
    // --print cannot answer a prompt, so a Deck tool that is neither allowed
    // nor disallowed is refused. Edit workers pre-approve call_service_tool
    // (the Deck grant still scopes which deck and services it reaches)
    // unless the job denies Deck mutation.
    const deckTools = n.denyDeckMutation ? CLAUDE_DECK_READ : CLAUDE_DECK_READ + "," + CLAUDE_DECK_CALL;
    // Browser tools (NOT-1820): an edit launch carrying the browser
    // server pre-approves its six `mcp__browser__*` tools alongside the
    // Deck tools; readonly never reaches this branch.
    const browserTools = browserEditToolsOf(n.extraMcpServers, n.mode)
      .map((tool) => `mcp__${BROWSER_MCP_SERVER_NAME}__${tool}`).join(",");
    args.push("--tools", CLAUDE_EDIT_TOOLS, "--allowedTools", CLAUDE_EDIT_TOOLS + "," + deckTools + (browserTools ? "," + browserTools : ""));
    if (n.denyDeckMutation) args.push("--disallowedTools", CLAUDE_DECK_CALL);
  }
  if (n.scratchDir) args.push(`--add-dir=${n.scratchDir}`);
  if (n.extraMcpServers.length) {
    // By file path only: the config carries the Deck Authorization
    // header (template or literal) and stdio env credentials, none of
    // which may be serialized into argv. The adapter run materializes
    // the file mode-0600 in the private scratch dir and removes it on
    // teardown (see materializeMcp / snapshotLaunchMcp).
    args.push(`--mcp-config=${claudeMcpConfigFilePath(n.scratchDir)}`, "--strict-mcp-config");
  }
  return args;
}

function argsForCodex(n) {
  if (n.resumeId) {
    const args = ["exec", "resume", "--json", "--skip-git-repo-check"];
    if (n.model) args.push("--model", n.model);
    if (n.pins.effort) args.push("-c", `model_reasoning_effort=${tomlString(n.pins.effort)}`);
    args.push(...codexMcpArgs(n));
    args.push(n.resumeId, "-");
    return args;
  }
  // Runner already isolates every job (its own workspace, scratch dir and
  // sandbox flag), so Codex's "trusted git directory" gate adds nothing and
  // refuses plain workspaces such as ~/work outright.
  const args = ["exec", "--json", "--skip-git-repo-check"];
  if (n.model) args.push("--model", n.model);
  args.push("--sandbox", n.sandbox);
  args.push("-C", n.cwd);
  if (n.scratchDir) args.push("--add-dir", n.scratchDir);
  if (n.pins.profile) args.push("--profile", n.pins.profile);
  if (n.pins.effort) args.push("-c", `model_reasoning_effort=${tomlString(n.pins.effort)}`);
  args.push(...codexMcpArgs(n), "-");
  return args;
}

function argsForCursor(n) {
  const args = ["--print", "--output-format", "stream-json"];
  if (n.model) args.push("--model", n.model);
  if (n.resumeId) args.push("--resume", n.resumeId);
  if (n.mode === "readonly") args.push("--mode", "plan");
  // The sandbox stays on wherever it can start (see cursorSandboxAvailable).
  // Only where cursor-agent's own probe fails does the run fall back to
  // --sandbox disabled, with a warning event (the Runner node's service unit
  // is then the isolation). A readonly run stays in plan mode either way.
  const sandboxOn = n.sandbox !== "danger-full-access" && n.cursorSandboxAvailable !== false;
  args.push("--sandbox", sandboxOn ? "enabled" : "disabled");
  if (n.mode === "edit") args.push("--force");
  args.push("--trust", "--workspace", n.workspaceRoot);
  if (n.scratchDir) args.push("--add-dir", n.scratchDir);
  return args;
}

function argsForMuse(n) {
  const args = ["exec", "--json"];
  if (n.model) args.push("--model", n.model);
  if (n.pins.effort) args.push("--reasoning-effort", n.pins.effort);
  if (n.pins.profile) args.push("--permission-profile", n.pins.profile);
  args.push("--workspace", n.workspaceRoot, "--trust-workspace");
  if (n.resumeId) args.push("--session-id", n.resumeId);
  if (n.mode === "readonly") {
    // Muse has no plan mode; write tools and the shell are disabled so a
    // readonly run cannot request edits through either path.
    args.push("--disable-write", "--disable-shell");
  } else {
    // Unattended edit runs cannot answer approval prompts; the OS sandbox
    // stays on unless danger-full-access was requested explicitly.
    args.push("--disable-approval");
  }
  if (n.sandbox === "danger-full-access") args.push("--disable-sandbox");
  return args;
}

const ARGS_FOR = { claude: argsForClaude, codex: argsForCodex, cursor: argsForCursor, muse: argsForMuse };

/**
 * Build a frozen launch plan `{ runtime, mode, sandbox, model, resumeId,
 * command, argv, stdin, cwd, env, mcpConfig, ... }` for a spec. Pure: performs no
 * I/O and spawns nothing. Throws LaunchAdapterError before any spawn on an
 * unsupported runtime, spec field, pin, sandbox/mode combination, MCP
 * server or secret-shaped environment request.
 *
 * Claude never serializes its MCP config into argv: `argv` carries
 * `--mcp-config=<scratchDir>/claude-mcp-config.json` instead, and the
 * adapter run materializes that exact config there mode-0600 before
 * spawning and removes it on teardown (`claudeMcpConfigPath`).
 *
 * `mcpConfig` is the canonical `{ mcpServers }` shape for every runtime.
 * Codex encodes it in argv; Claude materializes it to the scratch file
 * above; Cursor materializes it to `.cursor/mcp.json`
 * under `workspaceRoot` (`mcpConfigPath` — never the spawn `cwd` override,
 * which Cursor does not launch) and Muse applies it with
 * `muse mcp add-json --project` from `workspaceRoot` (`mcpCommands`).
 * The adapter run wraps EVERY spawner (real, contained, or double) in
 * that setup: it snapshots the touched project files before registering
 * and restores them afterwards, so launch-scoped MCP setup (run token
 * included) never persists in the repository — not on success, not on
 * spawn failure, not on registration failure. Restoration
 * is verified against the snapshot; a restoration failure (e.g. an
 * edit-capable child changed permissions or replaced a touched config
 * path) rejects with a redacted `MCP_RESTORE_FAILED` error instead of
 * returning success with launch-scoped config left behind. Concurrent
 * launches that touch the same workspace's files are serialized for the
 * whole snapshot/materialize/run/restore region, so one run can never
 * snapshot (and later restore) another run's merged config. Registration
 * failures are redacted before propagation: `execFile` errors embed the
 * full command line, whose `add-json` argument carries the run token.
 */
export function buildLaunchPlan(spec, { parentEnv = process.env, cursorSandboxAvailable: cursorSandbox = true } = {}) {
  const n = { ...normalizeSpec(spec, parentEnv), cursorSandboxAvailable: cursorSandbox };
  const args = ARGS_FOR[n.runtime](n);
  const argv = [n.binary, ...args];
  if (n.runtime === "muse") argv.unshift("/bin/sh", import.meta.dirname + "/muse-stdin.sh");
  const plan = {
    runtime: n.runtime,
    mode: n.mode,
    sandbox: n.sandbox,
    model: n.model,
    resumeId: n.resumeId,
    command: argv[0],
    argv,
    stdin: n.prompt,
    cwd: n.cwd,
    workspaceRoot: n.workspaceRoot,
    env: buildChildEnv(n.runtime, n, parentEnv),
    mcpConfig: mcpConfigOf(n.extraMcpServers),
  };
  if (n.runtime === "cursor" && n.sandbox !== "danger-full-access" && n.cursorSandboxAvailable === false) {
    plan.warnings = [CURSOR_SANDBOX_UNAVAILABLE_WARNING];
  }
  if (n.extraMcpServers.length && n.runtime === "cursor") {
    // Cursor launches --workspace workspaceRoot, so its MCP config must live
    // there too; the spawn cwd override must not relocate it.
    plan.mcpConfigPath = join(n.workspaceRoot, ".cursor", "mcp.json");
  }
  if (n.extraMcpServers.length && n.runtime === "claude") {
    plan.claudeMcpConfigPath = claudeMcpConfigFilePath(n.scratchDir);
  }
  if (n.extraMcpServers.length && n.runtime === "muse") {
    plan.mcpCommands = n.extraMcpServers.map((s) => [
      n.binary,
      "mcp",
      "add-json",
      s.name,
      JSON.stringify(canonicalMcpServer(s)),
      "--project",
    ]);
  }
  return deepFreeze(plan);
}

// -- stream normalization ------------------------------------------------------
//
// One parsed-event shape for every runtime:
//   { runtime, kind, text?, sessionId?, toolName?, exitCode?, subtype?,
//     usage?, total_cost_usd?, is_error? }
// kind is "session" | "message" | "tool" | "result" | "error" | "log".
// Only those fields are copied out of a native line — unknown fields are
// dropped, so parent secrets and provider payloads cannot leak into
// events. Text is scrubbed with the caller's redact values. Non-JSON
// lines and unrecognized objects become log events; known noise
// (partial-message deltas, reasoning items, item.started) is dropped.
//
// Result events (Claude-like `result`, Codex `turn.completed`, Muse
// `result`) additionally retain the native accounting fields `usage`,
// `total_cost_usd` and `is_error` under their native names and types, so
// Dealer's extractSpawnUsage can account for the native numbers off the
// normalized event. Retention is by presence and type, never truthiness:
// a zero cost, zero token counts and `is_error: false` are preserved,
// while absent fields stay absent and non-number/non-boolean/non-object
// shapes are dropped rather than coerced.

/** Deep-copy a native `usage` value, scrubbing any string leaves. */
function copyUsage(value, redactValues) {
  if (Array.isArray(value)) return value.map((item) => copyUsage(item, redactValues));
  if (isObject(value)) {
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [key, copyUsage(item, redactValues)]),
    );
  }
  return typeof value === "string" ? redactSecrets(value, redactValues) : value;
}

function makeEvent(runtime, kind, fields, redactValues) {
  const out = { runtime, kind };
  if (fields.text !== undefined && fields.text !== null) out.text = redactSecrets(String(fields.text), redactValues);
  if (fields.sessionId) out.sessionId = fields.sessionId;
  if (fields.toolName) out.toolName = fields.toolName;
  if (Number.isInteger(fields.exitCode)) out.exitCode = fields.exitCode;
  if (fields.subtype) out.subtype = fields.subtype;
  if (isObject(fields.usage)) out.usage = copyUsage(fields.usage, redactValues);
  if (typeof fields.total_cost_usd === "number" && Number.isFinite(fields.total_cost_usd)) {
    out.total_cost_usd = fields.total_cost_usd;
  }
  if (typeof fields.is_error === "boolean") out.is_error = fields.is_error;
  return out;
}

function contentText(content) {
  if (typeof content === "string") return content;
  if (Array.isArray(content)) {
    const parts = content
      .map((block) => (typeof block?.text === "string" ? block.text : null))
      .filter((part) => part !== null);
    return parts.length ? parts.join("") : JSON.stringify(content);
  }
  return content === undefined ? undefined : JSON.stringify(content);
}

function eventsFromBlocks(runtime, content, redactValues, sessionId) {
  if (typeof content === "string") {
    return content ? [makeEvent(runtime, "message", { text: content, sessionId }, redactValues)] : [];
  }
  if (!Array.isArray(content)) return [];
  const events = [];
  for (const block of content) {
    if (block?.type === "text" && typeof block.text === "string" && block.text) {
      events.push(makeEvent(runtime, "message", { text: block.text, sessionId }, redactValues));
    } else if (block?.type === "tool_use") {
      events.push(makeEvent(runtime, "tool", {
        toolName: block.name,
        text: block.input !== undefined ? JSON.stringify(block.input) : undefined,
        sessionId,
      }, redactValues));
    } else if (block?.type === "tool_result") {
      events.push(makeEvent(runtime, "tool", {
        toolName: block.name,
        text: contentText(block.content),
        sessionId,
      }, redactValues));
    }
    // "thinking" and other block types are dropped as noise.
  }
  return events;
}

function parseClaudeLike(runtime, obj, redactValues) {
  const sessionId = obj.session_id ?? obj.sessionId;
  switch (obj.type) {
    case "system":
      return [makeEvent(runtime, "session", { sessionId, subtype: obj.subtype }, redactValues)];
    case "assistant":
      return eventsFromBlocks(runtime, obj.message?.content, redactValues, sessionId);
    case "user": {
      const content = obj.message?.content;
      if (Array.isArray(content)) {
        return eventsFromBlocks(runtime, content.filter((b) => b?.type === "tool_result"), redactValues, sessionId);
      }
      return [];
    }
    case "result":
    case "error": {
      const subtype = obj.subtype;
      const text = typeof obj.result === "string" ? obj.result : obj.message;
      const kind = obj.type === "error" || subtype?.startsWith?.("error") ? "error" : "result";
      return [makeEvent(runtime, kind, {
        text, sessionId, subtype,
        usage: obj.usage, total_cost_usd: obj.total_cost_usd, is_error: obj.is_error,
      }, redactValues)];
    }
    case "tool_call":
      return [makeEvent(runtime, "tool", {
        toolName: obj.name ?? obj.tool_call?.name,
        text: contentText(obj.arguments ?? obj.input ?? obj.tool_call?.arguments),
        sessionId,
      }, redactValues)];
    case "stream_event":
      return [];
    default:
      return undefined;
  }
}

function parseCodexEvent(obj, redactValues) {
  const runtime = "codex";
  switch (obj.type) {
    case "thread.started":
      return [makeEvent(runtime, "session", { sessionId: obj.thread_id }, redactValues)];
    case "turn.started":
    case "item.started":
      return [];
    case "item.completed": {
      const item = obj.item ?? {};
      if (item.type === "agent_message") {
        return item.text ? [makeEvent(runtime, "message", { text: item.text }, redactValues)] : [];
      }
      if (item.type === "command_execution") {
        return [makeEvent(runtime, "tool", {
          toolName: "command_execution",
          text: item.aggregated_output ?? item.command,
          exitCode: item.exit_code,
        }, redactValues)];
      }
      if (item.type === "reasoning") return [];
      const text = contentText(item.output ?? item.result ?? item.text ?? item.changes);
      return text ? [makeEvent(runtime, "tool", { toolName: item.tool ?? item.server ?? item.type, text }, redactValues)] : [];
    }
    case "turn.completed":
      return [makeEvent(runtime, "result", {
        usage: obj.usage, total_cost_usd: obj.total_cost_usd, is_error: obj.is_error,
      }, redactValues)];
    case "turn.failed":
      return [makeEvent(runtime, "error", { text: obj.error?.message ?? obj.message }, redactValues)];
    case "error":
      return [makeEvent(runtime, "error", { text: obj.message }, redactValues)];
    default:
      return undefined;
  }
}

function parseMuseEvent(obj, redactValues) {
  const runtime = "muse";
  const sessionId = obj.session_id ?? obj.sessionId ?? obj.session?.id ?? obj.thread_id;
  if (obj.type === "session" || obj.type === "system") {
    return [makeEvent(runtime, "session", { sessionId, subtype: obj.subtype }, redactValues)];
  }
  if (obj.type === "error") {
    return [makeEvent(runtime, "error", { text: obj.message ?? obj.error?.message ?? obj.text, sessionId }, redactValues)];
  }
  if (obj.type === "result") {
    const raw = obj.result ?? obj.text ?? obj.output;
    return [makeEvent(runtime, "result", {
      text: typeof raw === "string" ? raw : contentText(raw), sessionId, subtype: obj.subtype,
      usage: obj.usage, total_cost_usd: obj.total_cost_usd, is_error: obj.is_error,
    }, redactValues)];
  }
  if (obj.type === "tool_call" || obj.type === "tool_use" || obj.type === "tool") {
    return [makeEvent(runtime, "tool", {
      toolName: obj.name ?? obj.tool?.name,
      text: contentText(obj.arguments ?? obj.input ?? obj.tool?.arguments),
      sessionId,
    }, redactValues)];
  }
  if (["message", "assistant", "response", "assistant_message"].includes(obj.type)) {
    const events = eventsFromBlocks(runtime, obj.message?.content ?? obj.content, redactValues, sessionId);
    if (events.length) return events;
    if (typeof obj.text === "string" && obj.text) {
      return [makeEvent(runtime, "message", { text: obj.text, sessionId }, redactValues)];
    }
    return [];
  }
  if (typeof obj.text === "string" && obj.text) {
    return [makeEvent(runtime, "message", { text: obj.text, sessionId }, redactValues)];
  }
  if (obj.content !== undefined) return eventsFromBlocks(runtime, obj.content, redactValues, sessionId);
  return undefined;
}

/**
 * Parse one native output line into unified events. The line is redacted
 * with `redactValues` before any text reaches an event.
 */
export function parseRuntimeLine(runtime, line, { stream = "stdout", redactValues = [] } = {}) {
  if (!RUNTIME_INFO[runtime]) fail([`unsupported runtime: ${JSON.stringify(runtime ?? null)}`]);
  const text = String(line).replace(/\r$/, "");
  if (!text.trim()) return [];
  if (stream !== "stdout") {
    return [makeEvent(runtime, "log", { text }, redactValues)];
  }
  let obj;
  try {
    obj = JSON.parse(text);
  } catch {
    return [makeEvent(runtime, "log", { text }, redactValues)];
  }
  if (obj === null || typeof obj !== "object" || Array.isArray(obj)) {
    return [makeEvent(runtime, "log", { text }, redactValues)];
  }
  const events =
    runtime === "codex"
      ? parseCodexEvent(obj, redactValues)
      : runtime === "muse"
        ? parseMuseEvent(obj, redactValues)
        : parseClaudeLike(runtime, obj, redactValues);
  return events ?? [makeEvent(runtime, "log", { text }, redactValues)];
}

function textBlocksOf(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return null;
  const parts = content
    .filter((block) => block?.type === "text" && typeof block.text === "string")
    .map((block) => block.text);
  return parts.length ? parts.join("") : null;
}

/**
 * The assistant-message text one native line carries, or null when the
 * line is not an assistant message. Claude/Cursor: an `assistant`
 * line's text blocks (joined exactly as normalization joins them, so
 * one native message stays one message even across several blocks).
 * Codex: an `agent_message` item's text. Muse: its message shapes.
 * An assistant line with no text yields "" so it still supersedes an
 * earlier message (which may carry a block the final message lacks).
 */
function assistantMessageText(runtime, obj) {
  if (obj === null || typeof obj !== "object" || Array.isArray(obj)) return null;
  if (runtime === "codex") {
    if (obj.type === "item.completed" && obj.item?.type === "agent_message") {
      return typeof obj.item.text === "string" ? obj.item.text : "";
    }
    return null;
  }
  if (runtime === "muse") {
    if (["message", "assistant", "response", "assistant_message"].includes(obj.type)) {
      const fromContent = textBlocksOf(obj.message?.content ?? obj.content);
      if (fromContent !== null) return fromContent;
      return typeof obj.text === "string" ? obj.text : "";
    }
    return null;
  }
  if (obj.type === "assistant") return textBlocksOf(obj.message?.content) ?? "";
  return null;
}

/**
 * Extract the first fenced ```agent-result block (fences included, the
 * exact substring) from `text`, or null when the text carries none.
 * This is only the extraction half of the worker-result rules in
 * src/node.js (`parseAgentResult`): the block found here is validated
 * there through the existing outcome rules before anything publishes.
 */
export function extractAgentResultBlock(text) {
  if (typeof text !== "string") return null;
  const match = /```agent-result[^\S\r\n]*\r?\n[\s\S]*?```/.exec(text);
  return match ? match[0] : null;
}

/**
 * The final assistant message text among normalized events: the last
 * `message` event's text, or null when no message event exists at all.
 * A `result` event's text never substitutes for an assistant message —
 * readonly result publication (NOT-1830) reads the final assistant
 * message only. Earlier messages are never consulted — a block in an
 * earlier message does not count when the final message carries none.
 */
export function finalAssistantTextFromEvents(events) {
  if (!Array.isArray(events)) return null;
  let lastAssistant = null;
  for (const event of events) {
    if (typeof event?.text !== "string") continue;
    if (event.kind === "message") lastAssistant = event.text;
  }
  return lastAssistant;
}

/**
 * Stateful parser for chunked streams: buffers partial lines per stream
 * so a line split across chunks still parses as one event.
 */
export function createEventParser(runtime, { redactValues = [] } = {}) {
  if (!RUNTIME_INFO[runtime]) fail([`unsupported runtime: ${JSON.stringify(runtime ?? null)}`]);
  const buffers = new Map();
  // Native final-assistant tracking (see assistantMessageText): kept at
  // the line level, before normalization can split one assistant
  // message into several text events or merge neighbors, and scrubbed
  // with the same redact values as every event text. An assistant line
  // supersedes the previous one even with empty text. A result line's
  // text is deliberately NOT retained as a fallback: readonly result
  // publication reads the final assistant message only, so a stream
  // with no assistant message yields no final assistant text at all.
  let lastAssistantText;
  const trackLine = (line, stream) => {
    if (stream !== "stdout") return;
    let obj;
    try {
      obj = JSON.parse(String(line).replace(/\r$/, ""));
    } catch {
      return;
    }
    const assistant = assistantMessageText(runtime, obj);
    if (assistant !== null) {
      lastAssistantText = redactSecrets(assistant, redactValues);
    }
  };
  const drain = (stream, flushAll) => {
    const buffered = buffers.get(stream) ?? "";
    const parts = buffered.split("\n");
    const complete = flushAll ? parts : parts.slice(0, -1);
    buffers.set(stream, flushAll ? "" : (parts.at(-1) ?? ""));
    return complete.flatMap((line) => {
      trackLine(line, stream);
      return parseRuntimeLine(runtime, line, { stream, redactValues });
    });
  };
  return {
    runtime,
    push(chunk, { stream = "stdout" } = {}) {
      buffers.set(stream, (buffers.get(stream) ?? "") + String(chunk));
      return drain(stream, false);
    },
    flush() {
      return [...buffers.keys()].flatMap((stream) => drain(stream, true));
    },
    /** Text of the final native assistant message seen, else undefined (a result line never substitutes). */
    finalAssistantText() {
      return lastAssistantText;
    },
  };
}

// -- running a plan ------------------------------------------------------------

/**
 * Rolling raw-output tail: keeps only a bounded suffix of the child's
 * output so a long-running child cannot grow memory without bound
 * while its most recent output stays available for a failure record.
 *
 * The retained window is deliberately LARGER than the stored-tail cap
 * (FAILURE_TAIL_MAX_BYTES) by an overlap of at least the longest known
 * secret value (and at least 16 KiB for unknown credential shapes).
 * The destructive final cap is applied only in `toString()`, after the
 * whole retained window has been scrubbed — never to raw output. That
 * ordering matters at the boundary: if raw output were capped to
 * 64 KiB first, a cut landing inside a credential would leave only its
 * suffix, which exact-value scrubbing can no longer recognize (and a
 * generic token pattern need not match). With the overlap retained, a
 * credential straddling the final cap boundary is still present in
 * full in the retained window and is scrubbed before the cap cuts.
 * Windows that were truncated also drop their partial first line, so
 * a fragment at the retained-window start cannot survive either.
 */
class TailCapture {
  #text = "";
  #secrets = [];
  #retainBytes = FAILURE_TAIL_MAX_BYTES;
  #truncated = false;

  constructor(secretValues = []) {
    this.#secrets = [...new Set((secretValues ?? []).filter(isNonEmptyString))];
    const maxSecretBytes = this.#secrets.reduce(
      (max, value) => Math.max(max, Buffer.byteLength(value, "utf8")),
      0,
    );
    this.#retainBytes =
      FAILURE_TAIL_MAX_BYTES + Math.max(maxSecretBytes, 16 * 1024);
  }

  push(chunk) {
    if (chunk === null || chunk === undefined) return;
    this.#text += String(chunk);
    const buf = Buffer.from(this.#text, "utf8");
    if (buf.length > this.#retainBytes) {
      this.#truncated = true;
      let start = buf.length - this.#retainBytes;
      // Advance past UTF-8 continuation bytes so trimming starts on a
      // character boundary (a mid-character start would decode to
      // U+FFFD), matching capFailureTail's boundary handling.
      while (start < buf.length && (buf[start] & 0xc0) === 0x80) start += 1;
      this.#text = buf.subarray(start).toString("utf8");
    }
  }

  /** Scrubbed, finally-capped tail (see class note on ordering). */
  toString() {
    let scrubbed = scrubFailureSecrets(this.#text, this.#secrets);
    if (this.#truncated) {
      // The retained window starts mid-stream: its first line is a
      // partial fragment (possibly the suffix of a secret cut by the
      // window trim). Drop it before capping; capFailureTail drops a
      // partial first line only when the byte cap overflows, but
      // scrubbing can shrink the window below that cap.
      const firstBreak = scrubbed.indexOf("\n");
      if (firstBreak >= 0) scrubbed = scrubbed.slice(firstBreak + 1);
    }
    return capFailureTail(scrubbed);
  }
}

function collectStringValues(value, out = []) {
  if (typeof value === "string") {
    if (value) out.push(value);
  } else if (Array.isArray(value)) {
    value.forEach((item) => collectStringValues(item, out));
  } else if (value && typeof value === "object") {
    Object.values(value).forEach((item) => collectStringValues(item, out));
  }
  return out;
}

/**
 * Rebuild a child-process failure with every secret value redacted from
 * its message and output fields. `execFile` failures embed the full
 * command line (including arguments), and Muse's `mcp add-json` argument
 * carries the run token, so the raw error must never propagate to a
 * caller that may log it.
 */
function redactError(error, redactValues) {
  const values = [...new Set((redactValues ?? []).filter(isNonEmptyString))];
  const clean = new Error(redactSecrets(error?.message ?? String(error), values));
  clean.name = error?.name ?? "Error";
  for (const key of ["code", "signal", "killed"]) {
    if (error && key in error) clean[key] = error[key];
  }
  if (error && "stdout" in error) clean.stdout = redactSecrets(error.stdout ?? "", values);
  if (error && "stderr" in error) clean.stderr = redactSecrets(error.stderr ?? "", values);
  if (error && "cmd" in error) clean.cmd = redactSecrets(error.cmd ?? "", values);
  return clean;
}

function secretEnvValues(env) {
  return Object.entries(env ?? {})
    .filter(([key]) => DENIED_ENV_RE.test(key) || RESERVED_ENV_KEYS.has(key))
    .map(([, value]) => value);
}

function execFileAsync(command, args, options, redactValues = []) {
  const values = [...secretEnvValues(options?.env), ...redactValues];
  return new Promise((resolvePromise, rejectPromise) => {
    execFile(command, args, options, (error) =>
      error ? rejectPromise(redactError(error, values)) : resolvePromise(),
    );
  });
}

function readBytesOrNull(path) {
  try {
    return readFileSync(path);
  } catch {
    return null;
  }
}

function snapshotFile(path) {
  return { path, bytes: readBytesOrNull(path) };
}

function lstatOrNull(path) {
  try {
    return lstatSync(path);
  } catch {
    return null;
  }
}

/** Remove whatever sits at `path` (file, symlink or directory tree). */
function removePath(path) {
  const st = lstatOrNull(path);
  if (!st) return;
  if (st.isSymbolicLink() || !st.isDirectory()) unlinkSync(path);
  else rmSync(path, { recursive: true, force: true });
}

/** Ensure `path` is a real directory, replacing a child-planted obstruction. */
function ensureDir(path) {
  const st = lstatOrNull(path);
  if (st && !st.isDirectory()) removePath(path);
  mkdirSync(path, { recursive: true });
}

/**
 * Restore one snapshotted file and verify the result against the snapshot.
 * A child may have replaced the path (file ↔ directory, symlink) while
 * running, so obstructions are removed first. Any failure — including a
 * post-restore mismatch — throws instead of being swallowed: returning
 * success with launch-scoped config (run token included) left behind
 * would silently leak the token into the repository.
 */
function restoreFile(snapshot) {
  let failure = null;
  try {
    if (snapshot.bytes === null) {
      removePath(snapshot.path);
    } else {
      ensureDir(dirname(snapshot.path));
      const st = lstatOrNull(snapshot.path);
      if (st && (st.isDirectory() || st.isSymbolicLink())) removePath(snapshot.path);
      writeFileSync(snapshot.path, snapshot.bytes);
    }
  } catch (error) {
    failure = error;
  }
  if (!failure) {
    const st = lstatOrNull(snapshot.path);
    if (snapshot.bytes === null) {
      if (st !== null) failure = new Error(`restored path still exists: ${snapshot.path}`);
    } else if (!st?.isFile()) {
      failure = new Error(`restored content does not match snapshot for ${snapshot.path}`);
    } else {
      const now = readBytesOrNull(snapshot.path);
      if (now === null || !now.equals(snapshot.bytes)) {
        failure = new Error(`restored content does not match snapshot for ${snapshot.path}`);
      }
    }
  }
  if (failure) throw failure;
}

// Recursive listing of a config tree (regular files and dirs; links skipped).
function listTree(root) {
  const files = new Map();
  const dirs = [];
  const walk = (dir, rel) => {
    let entries;
    try {
      entries = readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      const childRel = rel ? `${rel}/${entry.name}` : entry.name;
      if (entry.isDirectory()) {
        dirs.push(childRel);
        walk(join(dir, entry.name), childRel);
      } else if (entry.isFile()) {
        files.set(childRel, join(dir, entry.name));
      }
    }
  };
  walk(root, "");
  return { files, dirs };
}

function snapshotTree(root) {
  const { files, dirs } = listTree(root);
  const bytes = new Map();
  for (const [rel, path] of files) {
    const content = readBytesOrNull(path);
    if (content !== null) bytes.set(rel, content);
  }
  return { root, rootExisted: existsSync(root), files: bytes, dirs: new Set(dirs) };
}

function verifyTreeRestored(snap) {
  const failVerify = () => {
    throw new Error(`restored tree does not match snapshot for ${snap.root}`);
  };
  const st = lstatOrNull(snap.root);
  if (!snap.rootExisted) {
    if (st !== null) failVerify();
    return;
  }
  if (!st?.isDirectory()) failVerify();
  const current = listTree(snap.root);
  for (const rel of current.files.keys()) {
    if (!snap.files.has(rel)) failVerify();
  }
  for (const dir of current.dirs) {
    if (!snap.dirs.has(dir)) failVerify();
  }
  for (const dir of snap.dirs) {
    if (!current.dirs.includes(dir)) failVerify();
  }
  for (const [rel, bytes] of snap.files) {
    const path = current.files.get(rel);
    if (!path) failVerify();
    const now = readBytesOrNull(path);
    if (now === null || !now.equals(bytes)) failVerify();
  }
}

/**
 * Restore a snapshotted tree and verify it against the snapshot. Every
 * operation failure is collected and thrown (paths/errno only, never file
 * contents): silently continuing could leave launch-scoped config — run
 * token included — behind in the repository.
 */
function restoreTree(snap) {
  const failures = [];
  const attempt = (fn) => {
    try {
      fn();
    } catch (error) {
      failures.push(error);
    }
  };
  attempt(() => {
    const current = listTree(snap.root);
    for (const rel of current.files.keys()) {
      if (!snap.files.has(rel)) attempt(() => removePath(join(snap.root, rel)));
    }
    const addedDirs = current.dirs
      .filter((dir) => !snap.dirs.has(dir))
      .sort((a, b) => b.length - a.length);
    for (const dir of addedDirs) {
      attempt(() => {
        const path = join(snap.root, dir);
        const st = lstatOrNull(path);
        if (!st) return;
        if (st.isDirectory()) rmdirSync(path);
        else removePath(path);
      });
    }
    for (const [rel, bytes] of snap.files) {
      attempt(() => {
        const path = join(snap.root, rel);
        ensureDir(dirname(path));
        const st = lstatOrNull(path);
        if (st && (st.isDirectory() || st.isSymbolicLink())) removePath(path);
        writeFileSync(path, bytes);
      });
    }
    if (snap.rootExisted) {
      attempt(() => ensureDir(snap.root));
      for (const dir of snap.dirs) {
        attempt(() => ensureDir(join(snap.root, dir)));
      }
    } else {
      attempt(() => {
        const st = lstatOrNull(snap.root);
        if (!st) return;
        if (st.isDirectory()) rmdirSync(snap.root);
        else removePath(snap.root);
      });
    }
  });
  attempt(() => verifyTreeRestored(snap));
  if (failures.length > 0) {
    throw new Error(failures.map((f) => f?.message ?? String(f)).join("; "));
  }
}

/**
 * Capture every project file launch MCP setup may touch, returning a
 * restore function. Cursor touches `.cursor/mcp.json` under the
 * workspace; Muse project registration touches the workspace `.muse`
 * settings tree (plus root `muse.json` / `.muse.json` when present).
 * The restore function throws an aggregate error (paths/errno only) if
 * any part fails verification — callers must not report success while
 * launch-scoped config may still be on disk.
 */
function snapshotLaunchMcp(plan) {
  const restores = [];
  if (plan.claudeMcpConfigPath) {
    // Teardown removal only: the file is born with this run in the
    // private per-job scratch dir and must not outlive it. Verified:
    // a path still present after removal fails the restore loudly
    // (MCP_RESTORE_FAILED) instead of resolving with config left behind.
    restores.push(() => {
      removePath(plan.claudeMcpConfigPath);
      if (lstatOrNull(plan.claudeMcpConfigPath) !== null) {
        throw new Error(`restored path still exists: ${plan.claudeMcpConfigPath}`);
      }
    });
  }
  if (plan.mcpConfigPath) {
    const dir = dirname(plan.mcpConfigPath);
    const dirExisted = existsSync(dir);
    const file = snapshotFile(plan.mcpConfigPath);
    restores.push(() => {
      restoreFile(file);
      if (!dirExisted) {
        const st = lstatOrNull(dir);
        if (st) {
          if (st.isDirectory()) rmdirSync(dir);
          else removePath(dir);
        }
      }
    });
  }
  if (plan.runtime === "muse" && plan.mcpCommands?.length) {
    const root = plan.workspaceRoot ?? plan.cwd;
    const tree = snapshotTree(join(root, ".muse"));
    const rootFiles = [join(root, "muse.json"), join(root, ".muse.json")].map(snapshotFile);
    restores.push(() => {
      const failures = [];
      try {
        restoreTree(tree);
      } catch (error) {
        failures.push(error);
      }
      for (const file of rootFiles) {
        try {
          restoreFile(file);
        } catch (error) {
          failures.push(error);
        }
      }
      if (failures.length > 0) {
        throw new Error(failures.map((f) => f?.message ?? String(f)).join("; "));
      }
    });
  }
  return () => {
    const failures = [];
    for (const restore of restores) {
      try {
        restore();
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length > 0) {
      throw new Error(failures.map((f) => f?.message ?? String(f)).join("; "));
    }
  };
}

async function materializeMcp(plan) {
  if (plan.claudeMcpConfigPath && plan.mcpConfig) {
    // Claude reads --mcp-config from this file instead of argv, so the
    // Deck Authorization header and stdio env credentials never enter
    // the process arguments. Same config previously serialized inline
    // (url servers gain `type: "http"`), written mode-0600 into the
    // private job scratch; teardown removes it (snapshotLaunchMcp).
    const servers = {};
    for (const [name, server] of Object.entries(plan.mcpConfig.mcpServers)) {
      servers[name] = server.url ? { type: "http", ...server } : server;
    }
    mkdirSync(dirname(plan.claudeMcpConfigPath), { recursive: true });
    writeFileSync(plan.claudeMcpConfigPath, `${JSON.stringify({ mcpServers: servers }, null, 2)}\n`, { mode: 0o600 });
    // `mode` is ignored for a pre-existing file; enforce 0600 regardless.
    chmodSync(plan.claudeMcpConfigPath, 0o600);
  }
  if (plan.mcpConfigPath && plan.mcpConfig) {
    // Cursor reads MCP servers from .cursor/mcp.json in the launched workspace.
    let existing = {};
    try {
      existing = JSON.parse(readFileSync(plan.mcpConfigPath, "utf8"));
    } catch {
      existing = {};
    }
    // Cursor expands ${env:VAR} in mcp.json values; rewrite launch env
    // templates to that form so the file carries the variable name only —
    // never the token — for its whole lifetime on disk.
    const servers = {};
    for (const [name, server] of Object.entries(plan.mcpConfig.mcpServers)) {
      if (!server.headers) {
        servers[name] = server;
        continue;
      }
      const headers = {};
      for (const [key, value] of Object.entries(server.headers)) {
        headers[key] = String(value).replace(/\$\{(?!env:)([A-Za-z_][A-Za-z0-9_]*)\}/g, "${env:$1}");
      }
      servers[name] = { ...server, headers };
    }
    const merged = {
      ...existing,
      mcpServers: { ...(existing.mcpServers ?? {}), ...servers },
    };
    mkdirSync(dirname(plan.mcpConfigPath), { recursive: true });
    writeFileSync(plan.mcpConfigPath, `${JSON.stringify(merged, null, 2)}\n`);
  }
  for (const command of plan.mcpCommands ?? []) {
    // Muse registers project MCP servers in settings via `mcp add-json`.
    // --project scopes to the cwd project, so register from the launched
    // workspace, not the spawn cwd override.
    await execFileAsync(
      command[0],
      command.slice(1),
      { cwd: plan.workspaceRoot ?? plan.cwd, env: plan.env },
      collectStringValues(plan.mcpConfig),
    );
  }
}

// Per-workspace serialization for launches that materialize MCP config
// into shared project files (Cursor `.cursor/mcp.json`, Muse `.muse`
// settings). Snapshot/materialize/run/restore must be atomic per
// workspace: without it, concurrent run B would snapshot run A's merged
// config (run token included) and restore that snapshot last, permanently
// contaminating the repository config even though both restores ran.
const workspaceLocks = new Map();

function workspaceLockKey(plan) {
  let root = null;
  if (plan.mcpConfigPath) root = dirname(dirname(plan.mcpConfigPath));
  else if (plan.runtime === "muse" && plan.mcpCommands?.length) root = plan.workspaceRoot ?? plan.cwd;
  if (!root) return null;
  try {
    return realpathSync(root);
  } catch {
    return resolve(root);
  }
}

async function withWorkspaceLock(key, fn) {
  if (!key) return fn();
  const previous = workspaceLocks.get(key) ?? Promise.resolve();
  let release;
  const current = new Promise((resolvePromise) => {
    release = resolvePromise;
  });
  const tail = previous.then(
    () => current,
    () => current,
  );
  workspaceLocks.set(key, tail);
  await previous.catch(() => {});
  try {
    return await fn();
  } finally {
    release();
    if (workspaceLocks.get(key) === tail) workspaceLocks.delete(key);
  }
}

/** Real spawner: the only path that starts a child process. */
function abortError() {
  const error = new Error("launch aborted");
  error.name = "AbortError";
  error.code = "aborted";
  return error;
}

function defaultSpawn(plan, { parser, emit, signal, abortGraceMs, tailSecretValues = [] }) {
  const redactValues = [...secretEnvValues(plan.env), ...collectStringValues(plan.mcpConfig), ...tailSecretValues];
  return new Promise((resolvePromise, rejectPromise) => {
        // `detached` puts the child in its own process group so an abort
        // can terminate the whole tree (negative pid), not just the child.
        const child = spawn(plan.command, plan.argv.slice(1), {
          cwd: plan.cwd,
          env: plan.env,
          stdio: ["pipe", "pipe", "pipe"],
          detached: true,
        });
        const inputFailed = sendInput(child, plan.stdin);
        child.stdout.setEncoding("utf8");
        child.stderr.setEncoding("utf8");
        let flushed = false;
        const flushParser = () => {
          if (flushed) return;
          flushed = true;
          parser.flush().forEach(emit);
        };
        // Abort terminates the whole process group: SIGTERM first, then
        // SIGKILL after a grace window if the tree is still up. The spawn
        // promise settles only on `close`/`error`, so a caller awaiting
        // this run cannot clean up while the tree is still alive.
        const graceMs = Number.isFinite(abortGraceMs) ? abortGraceMs : 5_000;
        let killTimer = null;
        const signalGroup = (sig) => {
          try {
            if (Number.isInteger(child.pid)) process.kill(-child.pid, sig);
            else child.kill?.(sig);
          } catch {
            try { child.kill?.(sig); } catch { /* close/error still settles */ }
          }
        };
        const onAbort = () => {
          signalGroup("SIGTERM");
          if (killTimer === null) {
            killTimer = setTimeout(() => signalGroup("SIGKILL"), graceMs);
            killTimer.unref?.();
          }
        };
        if (signal) {
          if (signal.aborted) onAbort();
          else signal.addEventListener?.("abort", onAbort, { once: true });
        }
        const stdoutCapture = new TailCapture(redactValues);
        const stderrCapture = new TailCapture(redactValues);
        child.stdout.on("data", (chunk) => { stdoutCapture.push(chunk); parser.push(chunk).forEach(emit); });
        child.stderr.on("data", (chunk) => { stderrCapture.push(chunk); parser.push(chunk, { stream: "stderr" }).forEach(emit); });
        child.on("error", (error) => {
          signal?.removeEventListener?.("abort", onAbort);
          if (killTimer !== null) clearTimeout(killTimer);
          flushParser();
          const clean = redactError(error, redactValues);
          clean.stdoutTail = sanitizeFailureTail(stdoutCapture.toString(), redactValues);
          clean.stderrTail = sanitizeFailureTail(stderrCapture.toString(), redactValues);
          rejectPromise(clean);
        });
        child.on("close", (code, closeSignal) => {
          signal?.removeEventListener?.("abort", onAbort);
          if (killTimer !== null) clearTimeout(killTimer);
          // Flush buffered lines before settling so a caller awaiting the
          // run observes every event the child produced.
          flushParser();
          resolvePromise({
            exitCode: signal?.aborted ? 130 : (code === 0 && inputFailed() ? 1 : code ?? 1),
            ...(closeSignal ? { signal: closeSignal } : {}),
            stdoutTail: stdoutCapture.toString(),
            stderrTail: code === 0 && inputFailed() ? "Failed to deliver prompt to stdin" : stderrCapture.toString(),
          });
        });
  });
}

async function runWith(runtime, spec, { spawnFn, onEvent, parentEnv, signal, abortGraceMs }) {
  if (!isObject(spec)) fail(["launch spec must be an object"]);
  if (spec.runtime !== undefined && spec.runtime !== runtime) {
    fail([`launch spec runtime ${JSON.stringify(spec.runtime)} does not match adapter runtime ${runtime}`]);
  }
  // Building the plan first is the fail-before-spawn gate: an unsupported
  // combination throws here and the spawner is never invoked.
  parentEnv = resolveLaunchParentEnv(runtime, spec, parentEnv);
  const plan = buildLaunchPlan({ ...spec, runtime }, { parentEnv, ...hostLaunchOptions(runtime, parentEnv) });
  // Credential values the child was given (provider auth env, the grant
  // reference and any Deck run token): they must never survive into
  // parsed events or into the stored failure tail.
  const credentialValues = [
    ...deniedParentValues(runtime, parentEnv),
    ...(isNonEmptyString(spec.deck?.runToken) ? [spec.deck.runToken] : []),
    ...(isNonEmptyString(spec.grantRef) ? [spec.grantRef] : []),
    ...RUNTIME_INFO[runtime].authEnv
      .map((key) => plan.env?.[key])
      .filter(isNonEmptyString),
    ...(isNonEmptyString(plan.env?.AGENT_RUN_GRANT_REF) ? [plan.env.AGENT_RUN_GRANT_REF] : []),
    ...(isNonEmptyString(plan.env?.AGENT_DECK_RUN_TOKEN) ? [plan.env.AGENT_DECK_RUN_TOKEN] : []),
    ...(isNonEmptyString(plan.env?.ANTHROPIC_AUTH_TOKEN) ? [plan.env.ANTHROPIC_AUTH_TOKEN] : []),
  ];
  const redactValues = credentialValues;
  const tailSecretValues = [...credentialValues, ...secretEnvValues(spec.env)];
  const parser = createEventParser(runtime, { redactValues });
  const events = [];
  const emit = (event) => {
    events.push(event);
    onEvent?.(event);
  };
  // Limits warn, never fail work that can still run: a launch-time fallback
  // (e.g. cursor without its sandbox) is a visible event before any output.
  for (const text of plan.warnings ?? []) emit({ runtime, kind: "log", subtype: "warning", text });
  const stdoutCapture = new TailCapture(tailSecretValues);
  const stderrCapture = new TailCapture(tailSecretValues);
  const feed = (chunk, options) => {
    (options?.stream === "stderr" ? stderrCapture : stdoutCapture).push(chunk);
    return parser.push(chunk, options).forEach(emit);
  };

  const spawnImpl = spawnFn ?? ((p, helpers) => defaultSpawn(p, helpers));
  const helpers = { parser, emit, push: feed, flush: () => parser.flush().forEach(emit), signal, abortGraceMs, tailSecretValues };
  // With a signal, an abort must not settle the run while the spawner is
  // still finishing: the real spawner terminates the process group
  // (SIGTERM, then SIGKILL after the grace window) and flushes the parser
  // before its promise settles, and cooperative spawners receive
  // `helpers.signal` to stop their own work. So on abort we signal and
  // then AWAIT the spawned promise — cleanup in callers (scratch/grant
  // removal, completion) always happens after the tree is actually down
  // and every event has been emitted.
  const invokeSpawner = async () => {
    if (!signal) return spawnImpl(plan, helpers);
    const spawned = Promise.resolve().then(() => spawnImpl(plan, helpers));
    spawned.catch(() => {}); // settlement is awaited below on every path
    const abortedResult = { exitCode: 130, aborted: true };
    return new Promise((resolvePromise, rejectPromise) => {
      let settled = false;
      const finish = (fn, value) => {
        if (settled) return;
        settled = true;
        signal.removeEventListener?.("abort", onAbort);
        fn(value);
      };
      const onAbort = () => {
        spawned.then(
          (value) => finish(resolvePromise, value),
          () => finish(resolvePromise, abortedResult),
        );
      };
      if (signal.aborted) queueMicrotask(onAbort);
      else signal.addEventListener?.("abort", onAbort, { once: true });
      spawned.then(
        (value) => finish(resolvePromise, value),
        (error) => {
          if (signal.aborted) finish(resolvePromise, abortedResult);
          else finish(rejectPromise, error);
        },
      );
    }).catch((error) => {
      if (signal.aborted || error?.name === "AbortError") return abortedResult;
      throw error;
    });
  };
  // Launch MCP setup wraps EVERY spawner — the real child spawner, a
  // contained unit launch, or a double: snapshot before registering,
  // restore (verified) after the spawner settles, serialized per
  // workspace. Cursor reads the materialized `.cursor/mcp.json` and
  // Muse the registered project settings, so setup must land on disk
  // before any contained process starts and be rolled back afterwards
  // (run token included); a spawner that only inspects `plan.mcpConfig`
  // would mask exactly that production failure. Restoration failure
  // rejects with a redacted MCP_RESTORE_FAILED (primary failure kept as
  // `cause`) instead of returning success with launch-scoped config —
  // and its token — left in the repository.
  const runSpawn = async () => {
    const restore = snapshotLaunchMcp(plan);
    let produced;
    let primaryError = null;
    try {
      await materializeMcp(plan);
      produced = await invokeSpawner();
    } catch (error) {
      primaryError = error;
    }
    let restoreError = null;
    try {
      restore();
    } catch (error) {
      restoreError = error;
    }
    if (restoreError) {
      // Restore errors carry paths/errno only (never file contents), so
      // redacting the secret-shaped env values (run token, grant ref)
      // is sufficient and keeps the message diagnosable.
      const values = secretEnvValues(plan.env);
      const clean = new LaunchAdapterError(
        redactSecrets(
          `MCP config restoration failed; launch-scoped configuration may still contain the run token (${restoreError.message})`,
          values,
        ),
        "MCP_RESTORE_FAILED",
      );
      if (primaryError) clean.cause = redactError(primaryError, values);
      throw clean;
    }
    if (primaryError) throw primaryError;
    return produced;
  };
  const produced = await withWorkspaceLock(workspaceLockKey(plan), runSpawn);

  let exitCode = 0;
  let exitSignal = null;
  const consume = async (value) => {
    if (value === undefined || value === null) return;
    if (typeof value === "string" || Buffer.isBuffer(value)) {
      feed(value);
      return;
    }
    if (typeof value[Symbol.asyncIterator] === "function") {
      for await (const chunk of value) {
        if (signal?.aborted) break;
        feed(chunk);
      }
      return;
    }
    if (Array.isArray(value)) {
      for (const chunk of value) feed(chunk);
      return;
    }
    if (typeof value === "object") {
      if (Number.isInteger(value.exitCode)) exitCode = value.exitCode;
      if (typeof value.signal === "string" && value.signal) exitSignal = value.signal;
      // Raw tails reported by the spawner (the real spawner always
      // reports them) join the capture; a buffered `stderr` string is
      // captured for the failure record without feeding the parser a
      // second time (the launcher path already streamed it as events).
      if (typeof value.stdoutTail === "string") stdoutCapture.push(value.stdoutTail);
      if (typeof value.stderrTail === "string") stderrCapture.push(value.stderrTail);
      if (typeof value.stderr === "string" && value.stderr) stderrCapture.push(value.stderr);
      if (value.lines !== undefined) await consume(value.lines);
      else if (value.stdout !== undefined) await consume(value.stdout);
    }
  };
  await consume(produced);
  parser.flush().forEach(emit);

  const sessionEvent = events.find((event) => event.sessionId);
  // The final native assistant message (scrubbed like event text), when
  // the stream carried one: the node's readonly result publication
  // reads its agent-result block from exactly this text and no earlier
  // message. Absent entirely when the stream had no assistant text
  // (a result line never substitutes), so the result shape is
  // otherwise unchanged.
  const finalAssistantText = typeof parser.finalAssistantText === "function"
    ? parser.finalAssistantText()
    : undefined;
  const result = {
    plan,
    events,
    exitCode,
    aborted: Boolean(signal?.aborted),
    ...(sessionEvent ? { sessionId: sessionEvent.sessionId } : {}),
    ...(typeof finalAssistantText === "string" ? { finalAssistantText } : {}),
  };
  if (exitCode !== 0 || exitSignal !== null) {
    // Failed run: attach the structured failure (exit code/signal plus
    // the scrubbed, capped raw tails) so the worker can persist it on
    // the job record instead of reporting only "adapter exited N".
    const failure = buildFailure({
      exitCode,
      signal: exitSignal,
      stderrTail: stderrCapture.toString(),
      stdoutTail: stdoutCapture.toString(),
    }, tailSecretValues);
    result.signal = exitSignal;
    result.stdoutTail = failure.stdoutTail;
    result.stderrTail = failure.stderrTail;
    result.failure = failure;
  }
  return result;
}

function specFromMessage(message) {
  const payload = isObject(message?.payload) ? message.payload : (isObject(message) ? message : {});
  const job = isObject(payload.job) ? payload.job : {};
  const pick = (...values) => values.find((value) => value !== undefined);
  return {
    prompt: pick(payload.prompt, job.prompt),
    mode: pick(payload.mode, job.mode),
    model: pick(payload.model, job.model),
    resumeId: pick(payload.resumeId, job.resumeId, job.resumeSessionId),
    sandbox: pick(payload.sandbox, job.sandbox),
    scratchDir: pick(payload.scratchDir, job.scratchDir),
    pins: pick(payload.pins, job.pins),
    extraMcpServers: pick(payload.extraMcpServers, job.extraMcpServers),
    deck: pick(payload.deck, job.deck),
    deckId: pick(payload.deckId, job.deckId),
    grantRef: pick(payload.grantRef, job.grantRef),
    jobId: pick(payload.jobId, job.id),
    workspaceRoot: pick(payload.workspaceRoot, payload.workspace?.path, job.workspaceRoot, job.workspace?.path),
    cwd: pick(payload.cwd, job.cwd),
    binary: pick(payload.binary, job.binary),
    env: pick(payload.env, job.env),
  };
}

/**
 * Create a launch adapter for one runtime. Options:
 *   spawnFn   injectable spawner `(plan, helpers) => lines|{lines,exitCode}|asyncIterable`;
 *             defaults to the real child-process spawner. Tests pass doubles.
 *   parentEnv environment to build the explicit child env from (default process.env)
 *   onEvent   called with every parsed event during run()/send()
 *   signal    optional AbortSignal: aborting terminates the child process
 *             tree (real spawner) and settles the run as aborted
 *
 * The adapter satisfies the AdapterRegistry contract via `send(message)`,
 * which maps a protocol-shaped payload (prompt/mode/model/workspace/…)
 * to a launch spec and runs it. `buildLaunch` and `parseLine` expose the
 * pure pieces without spawning.
 */
export function createLaunchAdapter(runtime, { spawnFn, parentEnv = process.env, onEvent, signal, abortGraceMs } = {}) {
  if (!RUNTIME_INFO[runtime]) {
    fail([`unsupported runtime: ${JSON.stringify(runtime ?? null)} (expected one of ${LAUNCH_RUNTIMES.join(", ")})`]);
  }
  const checkedSpec = (spec) => {
    if (!isObject(spec)) fail(["launch spec must be an object"]);
    if (spec.runtime !== undefined && spec.runtime !== runtime) {
      fail([`launch spec runtime ${JSON.stringify(spec.runtime)} does not match adapter runtime ${runtime}`]);
    }
    return { ...spec, runtime };
  };
  const adapter = {
    runtime,
    name: runtime,
    binary: RUNTIME_INFO[runtime].binary,
    buildLaunch(spec, options = {}) {
      const checked = checkedSpec(spec);
      const env = options.parentEnv ?? parentEnv;
      return buildLaunchPlan(checked, {
        parentEnv: resolveLaunchParentEnv(runtime, checked, env),
        ...hostLaunchOptions(runtime, env),
      });
    },
    parseLine(line, options) {
      return parseRuntimeLine(runtime, line, options);
    },
    createParser(options) {
      return createEventParser(runtime, options);
    },
    run(spec, options = {}) {
      return runWith(runtime, spec, {
        spawnFn: options.spawnFn ?? spawnFn,
        onEvent: options.onEvent ?? onEvent,
        parentEnv: options.parentEnv ?? parentEnv,
        signal: options.signal ?? signal,
        abortGraceMs: options.abortGraceMs ?? abortGraceMs,
      });
    },
    async send(message, options = {}) {
      return adapter.run(specFromMessage(message), options);
    },
  };
  return adapter;
}
