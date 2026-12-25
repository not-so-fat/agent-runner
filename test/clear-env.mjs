// Preload before test imports so fixtures and their CLI children inherit only
// the Runner and Box settings supplied by the test itself.
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

for (const name of Object.keys(process.env)) {
  if (name.startsWith("AGENT_RUNNER_") || name.startsWith("AGENT_BOX_")) {
    delete process.env[name];
  }
}

// One scratch root per test process. `node --test` runs this preload in each
// test-file child (not in the runner parent), so each file points TMPDIR at
// its own root: every fixture it makes with tmpdir(), and every CLI it spawns
// with the inherited env, lands inside, and one removal at exit leaves nothing
// behind in the system temp dir, even when a test fails or forgets cleanup.
const root = mkdtempSync(join(tmpdir(), "agent-runner-test-"));
process.env.TMPDIR = root;
const cleanup = () => rmSync(root, { recursive: true, force: true });
process.once("exit", cleanup);
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"]) {
  process.once(signal, () => {
    cleanup();
    process.kill(process.pid, signal);
  });
}
