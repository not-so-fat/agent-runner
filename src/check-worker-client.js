// Main-thread client for the node check worker (see check-worker.js).
//
// One short-lived worker per check: the checks run every five minutes
// (capabilities, profile) or on a brief cache when a cap/failure needs
// a login reading, so a persistent worker buys nothing and a one-off
// worker can never wedge the node. The returned promise rejects when
// the worker errors or reports a failed check — callers keep and
// carry their last finished result.
import { Worker } from "node:worker_threads";

/**
 * Run one blocking local check in a worker thread. `payload` is the
 * plain-data message `src/check-worker.js` understands.
 */
export function runNodeCheck(payload) {
  return new Promise((resolve, reject) => {
    let worker;
    try {
      worker = new Worker(new URL("./check-worker.js", import.meta.url), { type: "module" });
    } catch (error) {
      reject(error);
      return;
    }
    let settled = false;
    const finish = (settle, value) => {
      if (settled) return;
      settled = true;
      worker.terminate().catch(() => {});
      settle(value);
    };
    worker.on("message", (message) => {
      if (message && message.ok === true) finish(resolve, message.result);
      else finish(reject, new Error(typeof message?.error === "string" && message.error ? message.error : "node check worker failed"));
    });
    worker.on("error", (error) => finish(reject, error));
    worker.on("messageerror", (error) => finish(reject, error));
    worker.on("exit", (code) => {
      if (code !== 0) finish(reject, new Error(`node check worker exited with code ${code}`));
    });
    try {
      worker.postMessage(payload);
    } catch (error) {
      finish(reject, error);
    }
  });
}
