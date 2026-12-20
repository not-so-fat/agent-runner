// Terminal-callback hook invocation: the runner's only delivery mechanism.
//
// A job's terminal transition commits one durable outbox row (see jobs.js);
// delivery means invoking the single configured hook executable with the
// job's opaque `wakeTarget` and run id as two separate argv entries:
//
//   hook <wakeTarget> <runId>
//
// The runner never parses, routes or interprets the wake target — session
// routing lives outside the runner, in whatever the hook wakes. The target
// is passed as one argv element (never through a shell), so spaces or shell
// metacharacters in an opaque handle cannot split or execute anything.
//
// Acknowledgement is by exit code only: exit 0 acknowledges the delivery.
// Exit 75 is the documented temporary-failure code (the hook asks to be
// retried); every other non-zero exit, a signal death, a spawn failure and
// a timeout are also failures that keep the delivery pending for retry —
// nothing but exit 0 ever acknowledges. Retries back off exponentially on
// the dispatcher's injected clock, so tests run on virtual time.

import { spawn as defaultSpawn } from "node:child_process";

/** Documented retryable hook exit code (temporary failure). */
export const CALLBACK_RETRY_EXIT_CODE = 75;

const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;

/**
 * Exponential retry delay after `attempts` failed attempts (attempts >= 1):
 * `min(maxMs, baseMs * 2^(attempts-1))`. The first retry waits `baseMs`.
 */
export function computeCallbackBackoffMs(attempts, { baseMs = 1_000, maxMs = 30_000 } = {}) {
  if (!Number.isInteger(attempts) || attempts < 1) {
    throw new TypeError("attempts must be a positive integer");
  }
  if (!Number.isFinite(baseMs) || baseMs <= 0) {
    throw new TypeError("baseMs must be a positive finite number");
  }
  if (!Number.isFinite(maxMs) || maxMs < baseMs) {
    throw new TypeError("maxMs must be a finite number >= baseMs");
  }
  return Math.min(maxMs, baseMs * 2 ** (attempts - 1));
}

/**
 * Encode the hook argv: `[wakeTargetArg, runId]` as two separate entries.
 * A string wake target passes through untouched; an object/array handle is
 * JSON-encoded into the single first entry. The run id is the job id.
 */
export function callbackArgv(wakeTarget, runId) {
  if (!isNonEmptyString(runId)) throw new TypeError("runId must be a non-empty string");
  let targetArg;
  if (typeof wakeTarget === "string") {
    if (wakeTarget.length === 0) throw new TypeError("wakeTarget string must be non-empty");
    targetArg = wakeTarget;
  } else if (wakeTarget !== null && typeof wakeTarget === "object") {
    targetArg = JSON.stringify(wakeTarget);
  } else {
    throw new TypeError("wakeTarget must be a non-empty string or an opaque object");
  }
  return [targetArg, runId];
}

/**
 * Invoke the configured hook once and resolve with its outcome:
 * `{ exitCode, signal, timedOut, error }`. `exitCode` is the process exit
 * code, or null when the child died by signal, could not be spawned, or
 * timed out. Hook output is discarded (`stdio: "ignore"`): wake delivery is
 * argv plus exit code only. `timeoutMs` > 0 kills the child after that long
 * and reports a retryable timed-out failure. This function never rejects
 * for hook/process failures — they are data for the retry schedule — but
 * rejects with TypeError for programmer errors (no hook, bad argv values).
 */
export function invokeCallbackHook({ hook, spawn = defaultSpawn, wakeTarget, runId, timeoutMs = 0 } = {}) {
  if (!isNonEmptyString(hook)) {
    throw new TypeError("callback hook must be a non-empty string path to the configured hook executable");
  }
  if (typeof spawn !== "function") throw new TypeError("spawn must be a function");
  if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
    throw new TypeError("timeoutMs must be a finite number >= 0");
  }
  const argv = callbackArgv(wakeTarget, runId);
  return new Promise((resolve) => {
    let child;
    try {
      child = spawn(hook, argv, { shell: false, stdio: "ignore" });
    } catch (error) {
      resolve({ exitCode: null, signal: null, timedOut: false, error: error instanceof Error ? error.message : String(error) });
      return;
    }
    let settled = false;
    let timedOut = false;
    let timer = null;
    const settle = (outcome) => {
      if (settled) return;
      settled = true;
      if (timer !== null) clearTimeout(timer);
      resolve({ timedOut, error: null, ...outcome });
    };
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        timedOut = true;
        try { child.kill?.("SIGKILL"); } catch { /* close/error still settles */ }
      }, timeoutMs);
      timer.unref?.();
    }
    child.on("error", (error) => {
      settle({
        exitCode: null,
        signal: null,
        error: error instanceof Error ? error.message : String(error),
      });
    });
    child.on("close", (code, signal) => {
      settle({ exitCode: typeof code === "number" ? code : null, signal: signal ?? null });
    });
  });
}
