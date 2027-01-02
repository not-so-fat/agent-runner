// Node profile conformance (NOT-1835): one `node-profile/1` served by
// the dispatcher, checked on the node, reported into the fleet.
//
// The dispatcher serves exactly one profile (the standalone default
// below unless one is configured programmatically). A node fetches it
// at startup and every five minutes (`NODE_PROFILE_CHECK_INTERVAL_MS`)
// and runs the shared check under the job identity — this node's own
// process environment (PATH, HOME, scratch), never a privileged or
// differently-configured probe context — so what the check sees is
// what a launched job sees. `agent-runner node doctor` runs the same
// check and prints the same lines.
//
// The check covers tool and client versions, PATH, and writable home
// and scratch. Required failures make the node nonconforming; the
// result is report-only (fleet state plus a deduplicated
// `node_nonconforming` incident — see src/fleet.js), never a
// scheduling gate: otherwise eligible jobs still flow. Optional
// capabilities (browser, container, xcode, os, arch) are reported
// separately in `capabilities` and never affect conformance.
//
// Publishing uses the fixed v2 failure vocabulary
// (`contract/node-report.schema.json`): a failed profile carries
// exactly one of `unsupported-profile` (the served profile id/version
// is not understood here), `probe-failed` (a version probe errored, or
// fetching the served profile itself failed — a profile that was
// never received is never checked against a fallback and reported
// conforming),
// or `version-unavailable` (a required binary/version is missing or
// unreadable, or a required writable/PATH check failed). The detail
// lives in the per-check lines (`tools.gh: no: binary not found`),
// never in free-form words on the published profile.
//
// This module opens no sockets and starts no timer; fetching is an
// injected async function and the caller owns the cadence.

import { execFileSync } from "node:child_process";
import { accessSync, constants as fsConstants, existsSync, rmSync, writeFileSync } from "node:fs";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { randomBytes } from "node:crypto";
import { runNodeCheck } from "./check-worker-client.js";

/** The one served profile's id. */
export const NODE_PROFILE_ID = "node-profile/1";

/** The one profile version this build can check against. */
export const NODE_PROFILE_VERSION = "1.0.0";

/** Node re-check cadence: startup, then every five minutes. */
export const NODE_PROFILE_CHECK_INTERVAL_MS = 300_000;

export const NODE_PROFILE_FAILURE_REASONS = Object.freeze([
  "unsupported-profile",
  "probe-failed",
  "version-unavailable",
]);

const SUPPORTED_PROFILE_VERSIONS = new Set([NODE_PROFILE_VERSION]);

// A served profile version is publishable only in the numeric
// major.minor.patch shape the v2 contract requires
// (`contract/node-report.schema.json`: ^[0-9]+\.[0-9]+\.[0-9]+$). Any
// other non-empty string (e.g. "future") is a malformed profile, never
// a version to copy into a v2 report. A well-shaped but unimplemented
// version (e.g. "9.9.9") still validates here and is reported as
// `unsupported-profile` by the check instead.
const PROFILE_VERSION_RE = /^[0-9]+\.[0-9]+\.[0-9]+$/;
const isProfileVersion = (v) => typeof v === "string" && PROFILE_VERSION_RE.test(v);

const tool = (name, binary) => Object.freeze({ name, binary, versionArgs: Object.freeze(["--version"]) });
const client = (name, binary, required = false) =>
  Object.freeze({ name, binary, versionArgs: Object.freeze(["--version"]), required });

/**
 * The standalone default profile served when a dispatcher configures
 * none: `gh` and `git` are required tools (the workspace credential
 * path and repository work both run through them), the four launch
 * clients are version-checked without gating conformance (a node
 * offers the subset it can serve through its runtime-capability
 * report, unchanged), and PATH / writable home / writable scratch are
 * always required environment checks.
 */
export const DEFAULT_NODE_PROFILE = Object.freeze({
  id: NODE_PROFILE_ID,
  version: NODE_PROFILE_VERSION,
  requiredTools: Object.freeze([tool("gh", "gh"), tool("git", "git")]),
  clients: Object.freeze([
    client("claude", "claude"),
    client("codex", "codex"),
    client("cursor", "cursor-agent"),
    client("muse", "muse"),
  ]),
  optionalCapabilities: Object.freeze(["os", "arch", "container", "browser", "xcode"]),
});

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

/** Validate a served profile shape. Returns `{ ok, errors }`. */
export function validateNodeProfile(profile) {
  const errors = [];
  if (!isObject(profile)) return { ok: false, errors: ["node profile must be an object"] };
  if (!isNonEmptyString(profile.id)) errors.push("node profile id must be a non-empty string");
  if (!isProfileVersion(profile.version)) {
    errors.push("node profile version must be a numeric major.minor.patch version string");
  }
  for (const field of ["requiredTools", "clients"]) {
    const entries = profile[field];
    if (entries === undefined) continue;
    if (!Array.isArray(entries)) { errors.push(`node profile ${field} must be an array when present`); continue; }
    const seen = new Set();
    for (const [i, entry] of entries.entries()) {
      if (!isObject(entry) || !isNonEmptyString(entry.name) || !isNonEmptyString(entry.binary)) {
        errors.push(`node profile ${field}[${i}] must name a binary`);
        continue;
      }
      if (seen.has(entry.name)) errors.push(`node profile ${field} repeats ${entry.name}`);
      seen.add(entry.name);
      if (entry.versionArgs !== undefined
        && (!Array.isArray(entry.versionArgs) || entry.versionArgs.some((a) => !isNonEmptyString(a)))) {
        errors.push(`node profile ${field}[${i}].versionArgs must be non-empty strings`);
      }
      if (entry.required !== undefined && typeof entry.required !== "boolean") {
        errors.push(`node profile ${field}[${i}].required must be a boolean when present`);
      }
    }
  }
  if (profile.optionalCapabilities !== undefined
    && (!Array.isArray(profile.optionalCapabilities)
      || profile.optionalCapabilities.some((name) => !isNonEmptyString(name)))) {
    errors.push("node profile optionalCapabilities must be an array of non-empty strings");
  }
  return errors.length > 0 ? { ok: false, errors } : { ok: true, errors: [] };
}

/** Assert a served profile, returning a frozen deep copy. */
export function normalizeNodeProfile(profile = DEFAULT_NODE_PROFILE) {
  const verdict = validateNodeProfile(profile);
  if (!verdict.ok) throw new TypeError(`invalid node profile: ${verdict.errors.join("; ")}`);
  return Object.freeze({
    id: profile.id,
    version: profile.version,
    requiredTools: Object.freeze((profile.requiredTools ?? []).map((entry) => Object.freeze({
      name: entry.name,
      binary: entry.binary,
      versionArgs: Object.freeze([...(entry.versionArgs ?? ["--version"])]),
    }))),
    clients: Object.freeze((profile.clients ?? []).map((entry) => Object.freeze({
      name: entry.name,
      binary: entry.binary,
      versionArgs: Object.freeze([...(entry.versionArgs ?? ["--version"])]),
      required: entry.required === true,
    }))),
    optionalCapabilities: Object.freeze([...(profile.optionalCapabilities ?? [])]),
  });
}

function resolveExecutable(binary, env) {
  if (!isNonEmptyString(binary)) return null;
  if (binary.includes("/")) {
    try { accessSync(binary, fsConstants.X_OK); return binary; } catch { return null; }
  }
  for (const dir of String(env?.PATH ?? "").split(":").filter(Boolean)) {
    const candidate = join(dir, binary);
    try {
      accessSync(candidate, fsConstants.X_OK);
      return candidate;
    } catch { /* keep scanning PATH */ }
  }
  return null;
}

function defaultProbeVersion(binaryPath, versionArgs, env, timeoutMs, cwd) {
  // SIGKILL (not the default SIGTERM): a wedged or signal-ignoring
  // binary must not hang the synchronous check past its timeout.
  // Probes run from the scratch directory, never the daemon cwd, so
  // a probe's own working-directory writes cannot land in either.
  const out = execFileSync(binaryPath, versionArgs, {
    encoding: "utf8",
    env,
    timeout: timeoutMs,
    killSignal: "SIGKILL",
    ...(cwd && existsSync(cwd) ? { cwd } : {}),
    stdio: ["ignore", "pipe", "pipe"],
  });
  return typeof out === "string" ? out : String(out ?? "");
}

// First line, trimmed, capped: probe output text never crosses the
// wire beyond this short version token.
function versionToken(text) {
  const first = String(text ?? "").split(/\r?\n/).map((line) => line.trim()).find(Boolean) ?? "";
  return first.slice(0, 120);
}

function writableProbe(dir) {
  if (!isNonEmptyString(dir)) return false;
  const probe = join(dir, `.agent-runner-node-profile-probe-${process.pid}-${randomBytes(6).toString("hex")}`);
  try {
    writeFileSync(probe, "ok\n", { flag: "wx" });
    rmSync(probe, { force: true });
    return true;
  } catch {
    try { rmSync(probe, { force: true }); } catch { /* best effort */ }
    return false;
  }
}

/**
 * Run the shared profile check. Synchronous (version probes are
 * bounded synchronous execs, like the capability probes in
 * adapters.js). Deps are injectable for tests: `env`, `homeDir`,
 * `scratchDir`, `nodeVersion`, `probeVersion(binaryPath, args, env)`,
 * `probeTimeoutMs`, `now`, and `optionalCapabilities` overrides
 * (`{ browser: { offered, version } }` etc. — production wiring
 * supplies the browser offer from its worker-MCP snapshot).
 * `profileFetchFailed` marks a failed fetch of the served profile:
 * no profile was received, so the check reports nonconformance
 * (`profile: no: profile fetch failed`, reason `probe-failed`)
 * instead of checking a fallback profile and possibly presenting
 * false conformance to a profile that was never received.
 */
export function runNodeProfileCheck(profile = DEFAULT_NODE_PROFILE, {
  nodeId = "node",
  env = process.env,
  homeDir = env?.HOME || homedir(),
  scratchDir = tmpdir(),
  nodeVersion = process.version,
  probeVersion,
  probeTimeoutMs = 5_000,
  now = Date.now,
  optionalCapabilities: optionalOverrides = {},
  platform = process.platform,
  arch = process.arch,
  profileFetchFailed = false,
} = {}) {
  const validation = validateNodeProfile(profile);
  const malformed = !validation.ok;
  const served = malformed
    ? { id: NODE_PROFILE_ID, version: NODE_PROFILE_VERSION, requiredTools: [], clients: [], optionalCapabilities: [] }
    : normalizeNodeProfile(profile);
  const checkedAt = now();
  const probe = typeof probeVersion === "function"
    ? probeVersion
    : (path, args) => defaultProbeVersion(path, args, env, probeTimeoutMs, scratchDir);

  const capabilities = [];
  const offered = (name, version) => capabilities.push({ name, offered: true, version: version ?? null });
  if (platform) offered("os", platform);
  if (arch) offered("arch", arch);
  if (isNonEmptyString(env?.container)) offered("container", env.container);
  for (const [name, override] of Object.entries(optionalOverrides ?? {})) {
    if (override?.offered === true) offered(name, override.version ?? null);
  }

  const checks = [];
  const push = (name, required, ok, reason, { kind = null, version = null } = {}) => {
    const status = ok ? "yes" : "no";
    checks.push({
      name,
      required: required === true,
      ok,
      status,
      reason,
      line: `${name}: ${status}: ${reason}`,
      version,
      ...(kind ? { failureKind: kind } : {}),
    });
  };

  if (profileFetchFailed) {
    push("profile", true, false, "profile fetch failed", { kind: "probe-failed" });
    return finalizeReport({ served, nodeId, checkedAt, checks, capabilities });
  }

  if (malformed || served.id !== NODE_PROFILE_ID || !SUPPORTED_PROFILE_VERSIONS.has(served.version)) {
    push("profile", true, false, "unsupported profile version", { kind: "unsupported-profile" });
    return finalizeReport({ served, nodeId, checkedAt, checks, capabilities });
  }

  const checkBinary = (prefix, entry, required) => {
    const name = `${prefix}.${entry.name}`;
    const resolved = resolveExecutable(entry.binary, env);
    if (resolved === null) {
      push(name, required, false, "binary not found", { kind: "version-unavailable" });
      return;
    }
    let text;
    try {
      text = probe(resolved, [...entry.versionArgs]);
    } catch (error) {
      if (error?.code === "ENOENT") {
        push(name, required, false, "binary not found", { kind: "version-unavailable" });
      } else {
        push(name, required, false, "probe failed", { kind: "probe-failed" });
      }
      return;
    }
    const version = versionToken(text);
    if (!version) {
      push(name, required, false, "version unavailable", { kind: "version-unavailable" });
      return;
    }
    push(name, required, true, version, { version });
  };

  for (const entry of served.requiredTools) checkBinary("tools", entry, true);
  // The running Node itself is a known version, never a PATH probe.
  if (isNonEmptyString(nodeVersion)) push("tools.node", true, true, nodeVersion, { version: nodeVersion });
  else push("tools.node", true, false, "version unavailable", { kind: "version-unavailable" });
  for (const entry of served.clients) checkBinary("clients", entry, entry.required === true);

  const pathEntries = String(env?.PATH ?? "").split(":").filter(Boolean);
  if (pathEntries.length > 0) push("path", true, true, `${pathEntries.length} entr${pathEntries.length === 1 ? "y" : "ies"}`);
  else push("path", true, false, "PATH is empty", { kind: "version-unavailable" });

  const homeOk = writableProbe(homeDir);
  push("home.writable", true, homeOk, homeOk ? "writable" : "not writable", { kind: "version-unavailable" });
  const scratchOk = writableProbe(scratchDir);
  push("scratch.writable", true, scratchOk, scratchOk ? "writable" : "not writable", { kind: "version-unavailable" });

  return finalizeReport({ served, nodeId, checkedAt, checks, capabilities });
}

function finalizeReport({ served, nodeId, checkedAt, checks, capabilities }) {
  const failing = checks.filter((c) => c.required && !c.ok);
  const conforms = failing.length === 0;
  let reason = null;
  if (!conforms) {
    if (failing.some((c) => c.failureKind === "unsupported-profile")) reason = "unsupported-profile";
    else if (failing.some((c) => c.failureKind === "probe-failed")) reason = "probe-failed";
    else reason = "version-unavailable";
  }
  const report = {
    // Always publish under the one id this build understands: an
    // unsupported served profile keeps its served `version` and the
    // fixed `unsupported-profile` reason, but retaining an unknown id
    // would make the report unstorable (sanitizeNodeProfileReport
    // rejects unknown ids), so heartbeat could never publish the
    // nonconforming incident.
    id: NODE_PROFILE_ID,
    version: served.version,
    nodeId,
    conforms,
    status: conforms ? "conforms" : "failed",
    reason,
    checkedAt,
    checks: checks.map(({ failureKind: _drop, ...check }) => check),
    capabilities,
  };
  return sanitizeNodeProfileReport(report) ?? report;
}

/** Doctor/fleet display lines, one per check, in check order. */
export function formatNodeProfileLines(report) {
  return (report?.checks ?? []).map((check) => check.line);
}

/**
 * Project a check report onto the v2 node-report contract
 * (`contract/node-report.schema.json`): fixed failure reasons only,
 * offered optional capabilities with probed versions.
 */
export function toNodeReportV2(report) {
  if (!isObject(report)) return null;
  return {
    contractVersion: "2.0.0",
    nodeId: isNonEmptyString(report.nodeId) ? report.nodeId : "node",
    profile: {
      // Only a numeric major.minor.patch version may be published:
      // a malformed served version falls back to the one version this
      // build understands rather than emitting an invalid v2 report.
      version: isProfileVersion(report.version) ? report.version : NODE_PROFILE_VERSION,
      status: report.conforms === true ? "conforms" : "failed",
      reason: report.conforms === true
        ? null
        : (NODE_PROFILE_FAILURE_REASONS.includes(report.reason) ? report.reason : "version-unavailable"),
    },
    capabilities: (report.capabilities ?? [])
      .filter((c) => c?.offered === true && isNonEmptyString(c.name))
      .map((c) => ({ name: c.name, version: isNonEmptyString(c.version) ? c.version : null })),
  };
}

const REPORT_CHECK_KEYS = new Set(["name", "required", "ok", "status", "reason", "line", "version"]);

/**
 * Allowlist-sanitize a profile report crossing a trust boundary
 * (heartbeat storage, fleet projection). Returns null when the value
 * is not a well-formed report for this profile id — except a failed
 * `unsupported-profile` report under an unknown id, which is
 * normalized to this id so the failure can be published and stored.
 * Check lines are rebuilt from their parts so no smuggled text survives.
 */
export function sanitizeNodeProfileReport(report) {
  if (!isObject(report)) return null;
  if (report.id !== NODE_PROFILE_ID) {
    // An unknown profile id is storable only as a failed
    // unsupported-profile report (normalized to the known id below):
    // a node must be able to publish that it cannot understand the
    // served profile. A conforming (or otherwise-reasoned) report
    // under an unknown id is never implied conformance evidence.
    if (!isNonEmptyString(report.id)
      || report.conforms !== false
      || report.reason !== "unsupported-profile") return null;
  }
  // The version must be in the publishable major.minor.patch shape
  // (and short enough to survive the bound below untruncated), or
  // the stored report could never project onto a valid v2 report.
  if (!isProfileVersion(report.version) || report.version.length > 40 || typeof report.conforms !== "boolean") return null;
  if (report.conforms && report.reason !== null) return null;
  if (!report.conforms && !NODE_PROFILE_FAILURE_REASONS.includes(report.reason)) return null;
  if (!Array.isArray(report.checks)) return null;
  const checks = [];
  for (const check of report.checks) {
    if (!isObject(check) || Object.keys(check).some((k) => !REPORT_CHECK_KEYS.has(k) && k !== "failureKind")) return null;
    if (!isNonEmptyString(check.name) || typeof check.required !== "boolean" || typeof check.ok !== "boolean") return null;
    if (!["yes", "no"].includes(check.status) || !isNonEmptyString(check.reason)) return null;
    if ((check.status === "yes") !== check.ok) return null;
    checks.push({
      name: check.name.slice(0, 120),
      required: check.required,
      ok: check.ok,
      status: check.status,
      reason: check.reason.slice(0, 200),
      line: `${check.name}: ${check.status}: ${check.reason}`.slice(0, 340),
      version: isNonEmptyString(check.version) ? check.version.slice(0, 120) : null,
    });
  }
  const capabilities = Array.isArray(report.capabilities)
    ? report.capabilities
      .filter((c) => isObject(c) && isNonEmptyString(c.name) && c.offered === true)
      .map((c) => ({
        name: c.name.slice(0, 60),
        offered: true,
        version: isNonEmptyString(c.version) ? c.version.slice(0, 120) : null,
      }))
    : [];
  return {
    id: NODE_PROFILE_ID,
    version: report.version.slice(0, 40),
    nodeId: isNonEmptyString(report.nodeId) ? report.nodeId.slice(0, 200) : null,
    conforms: report.conforms,
    status: report.conforms ? "conforms" : "failed",
    reason: report.conforms ? null : report.reason,
    checkedAt: Number.isFinite(report.checkedAt) ? report.checkedAt : null,
    checks,
    capabilities,
  };
}

/**
 * Create the node's profile checker: fetch the served profile and
 * run the shared check, caching the report between refreshes. The
 * standalone default (or the configured `profile`) applies only when
 * no `fetchProfile` is supplied: once a fetcher is configured, a
 * fetch that throws or returns no profile is a failed fetch and the
 * report is nonconforming (`probe-failed`) — never false conformance
 * to a fallback profile that was never received from the dispatcher.
 * Checking never blocks node startup: the failure is reported, not
 * thrown. The caller invokes `refresh()` at startup and on its
 * five-minute timer; heartbeats carry `report()`.
 */
export function createNodeProfileChecker({
  fetchProfile = null,
  profile = null,
  intervalMs = NODE_PROFILE_CHECK_INTERVAL_MS,
  ...checkDeps
} = {}) {
  if (!Number.isFinite(intervalMs) || intervalMs <= 0) {
    throw new TypeError("node profile check intervalMs must be a positive finite number");
  }
  let cached = null;
  let cachedAt = null;
  let inflight = null;
  const nowFn = typeof checkDeps.now === "function" ? checkDeps.now : Date.now;
  // The synchronous check shells out through `execFileSync` version
  // probes; on a node's main thread that stalls heartbeats (NOT-2007).
  // With only plain-data check deps (production wiring) the check runs
  // in a worker thread instead and `report()` keeps carrying the last
  // finished result. Function-valued deps (an injected `probeVersion`,
  // a fake `now` clock) are test seams that cannot cross to a worker,
  // so they keep the synchronous path.
  const workerEligible = !("now" in checkDeps)
    && Object.values(checkDeps).every((value) => typeof value !== "function");
  return {
    intervalMs,
    report() { return cached; },
    refresh() {
      if (inflight !== null) return inflight;
      inflight = (async () => {
        let served = null;
        let fetchFailed = false;
        if (typeof fetchProfile === "function") {
          try {
            served = await fetchProfile();
            if (served === null || served === undefined) fetchFailed = true;
          } catch { fetchFailed = true; }
        }
        const profileArg = fetchFailed
          ? DEFAULT_NODE_PROFILE
          : (served ?? profile ?? DEFAULT_NODE_PROFILE);
        if (workerEligible) {
          cached = await runNodeCheck({
            kind: "profile",
            profile: profileArg,
            options: { ...checkDeps, ...(fetchFailed ? { profileFetchFailed: true } : {}) },
          });
        } else {
          cached = fetchFailed
            ? runNodeProfileCheck(DEFAULT_NODE_PROFILE, { ...checkDeps, profileFetchFailed: true })
            : runNodeProfileCheck(profileArg, checkDeps);
        }
        cachedAt = nowFn();
        return cached;
      })().finally(() => { inflight = null; });
      return inflight;
    },
    async refreshIfStale() {
      if (cached === null || nowFn() - cachedAt >= intervalMs) return this.refresh();
      return cached;
    },
  };
}
