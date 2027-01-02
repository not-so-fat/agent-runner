// Worker-thread entry for the node's blocking local checks (NOT-2007).
//
// Capability discovery, per-runtime login fingerprints and the node
// profile check all shell out through `execFileSync` probes. Running
// them on the pull node's main thread stalls heartbeats for as long as
// the slowest probe round takes, and 60s of silence used to lose every
// running job. This worker runs the exact same synchronous checks off
// the main thread; the main thread keeps the last finished result and
// heartbeats carry that.
//
// Payloads are plain structured-cloneable data only (env snapshots,
// probe timeouts, the served profile). Function-valued test seams
// stay on the main thread in their callers — they are test doubles,
// never the production check path.
import { parentPort } from "node:worker_threads";
import { discoverLocalCapabilities, LAUNCH_RUNTIMES } from "./adapters.js";
import { readLoginFingerprint } from "./usage-caps.js";
import { runNodeProfileCheck } from "./node-profile.js";

function runCheck(payload) {
  if (!payload || typeof payload !== "object") throw new TypeError("check payload must be an object");
  if (payload.kind === "capabilities") {
    return discoverLocalCapabilities({
      env: payload.env ?? process.env,
      loginFor: (runtime) => readLoginFingerprint(runtime, { env: payload.env ?? process.env }),
      ...(payload.workerMcpServers !== undefined ? { workerMcpServers: payload.workerMcpServers } : {}),
      ...(payload.probeTimeoutMs !== undefined ? { probeTimeoutMs: payload.probeTimeoutMs } : {}),
    });
  }
  if (payload.kind === "login") {
    const env = payload.env ?? process.env;
    const runtimes = Array.isArray(payload.runtimes) && payload.runtimes.length > 0
      ? payload.runtimes
      : [...LAUNCH_RUNTIMES];
    const fingerprints = {};
    for (const runtime of runtimes) {
      try {
        fingerprints[runtime] = readLoginFingerprint(runtime, { env });
      } catch {
        fingerprints[runtime] = null;
      }
    }
    return fingerprints;
  }
  if (payload.kind === "profile") {
    return runNodeProfileCheck(payload.profile ?? undefined, payload.options ?? {});
  }
  throw new TypeError(`unknown check kind: ${String(payload.kind)}`);
}

parentPort?.on("message", (payload) => {
  try {
    parentPort.postMessage({ ok: true, result: runCheck(payload) });
  } catch (error) {
    parentPort.postMessage({
      ok: false,
      error: error && typeof error.message === "string" ? error.message : String(error),
    });
  }
});
