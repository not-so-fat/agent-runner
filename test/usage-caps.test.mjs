// A node's usage-limit cap is re-checked against live provider usage:
// once a live reading taken after the cap shows the client usable, the
// cap drops and queued jobs for that client start again instead of
// waiting on an old "usage limited until" record.

import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { discoverLocalCapabilities, sanitizeRuntimeCapabilities } from "../src/adapters.js";
import { createJobDispatcher } from "../src/jobs.js";
import { createPullNode } from "../src/leases.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";
import {
  codexUsableFromRateLimits,
  createUsageCapTracker,
  readCodexUsage,
} from "../src/usage-caps.js";
import { seedDeckKey } from "./seed-deck-key.mjs";

const DECK_ID = "7eb62206-f3a3-44d1-99e5-8f40b39be084";
const HIT_AT = Date.UTC(2026, 11, 25, 20, 22, 0);
// The stale record: "capped until" a day later.
const STALE_RESET_AT = HIT_AT + 24 * 3_600_000;

// Shape recorded from `codex app-server` account/rateLimits/read
// (codex-cli 0.177.4, 2026-12-25), account fields dropped.
const LIVE_USABLE = {
  ordinaryUsageAllowed: true,
  rateLimits: {
    limitId: "codex",
    primary: { usedPercent: 1, windowDurationMins: 300, resetsAt: 1798259211 },
    secondary: { usedPercent: 0, windowDurationMins: 10080, resetsAt: 1798846011 },
    rateLimitReachedType: null,
  },
};

test("codexUsableFromRateLimits reads ordinaryUsageAllowed, else the windows", () => {
  assert.equal(codexUsableFromRateLimits(LIVE_USABLE), true);
  assert.equal(codexUsableFromRateLimits({ ...LIVE_USABLE, ordinaryUsageAllowed: false }), false);
  const { ordinaryUsageAllowed: _, ...noFlag } = LIVE_USABLE;
  assert.equal(codexUsableFromRateLimits(noFlag), true);
  assert.equal(codexUsableFromRateLimits({
    rateLimits: { ...noFlag.rateLimits, primary: { usedPercent: 100 } },
  }), false);
  assert.equal(codexUsableFromRateLimits({
    rateLimits: { ...noFlag.rateLimits, rateLimitReachedType: "primary" },
  }), false);
  assert.equal(codexUsableFromRateLimits({}), null);
  assert.equal(codexUsableFromRateLimits(null), null);
});

function stubAppServer(result, { error = false } = {}) {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-usage-caps-"));
  const bin = join(dir, "codex");
  writeFileSync(bin, [
    `#!${process.execPath}`,
    'import { createInterface } from "node:readline";',
    "const rl = createInterface({ input: process.stdin });",
    "const seen = [];",
    "rl.on(\"line\", (line) => {",
    "  const m = JSON.parse(line);",
    "  seen.push(m.method);",
    "  if (m.method === \"initialize\") process.stdout.write(JSON.stringify({ jsonrpc: \"2.0\", id: m.id, result: { userAgent: \"stub\" } }) + \"\\n\");",
    "  if (m.method === \"account/rateLimits/read\") {",
    `    if (!seen.includes("initialized")) process.exit(3);`,
    `    const reply = ${error ? '{ error: { code: -32601, message: "no" } }' : `{ result: ${JSON.stringify(result)} }`};`,
    "    process.stdout.write(JSON.stringify({ jsonrpc: \"2.0\", id: m.id, ...reply }) + \"\\n\");",
    "  }",
    "  if (![\"initialize\", \"initialized\", \"account/rateLimits/read\"].includes(m.method)) process.exit(4);",
    "});",
    "",
  ].join("\n"));
  chmodSync(bin, 0o755);
  return bin;
}

test("readCodexUsage does the App Server handshake and one rate-limit read", async () => {
  const usable = await readCodexUsage({ binary: stubAppServer(LIVE_USABLE), now: () => 42 });
  assert.deepEqual(usable, { usable: true, observedAt: 42 });
  const limited = await readCodexUsage({
    binary: stubAppServer({ ...LIVE_USABLE, ordinaryUsageAllowed: false }), now: () => 43,
  });
  assert.deepEqual(limited, { usable: false, observedAt: 43 });
  assert.equal(await readCodexUsage({ binary: stubAppServer(null, { error: true }) }), null);
  assert.equal(await readCodexUsage({ binary: "/nonexistent/codex" }), null);
});

test("a cap clears only on a usable live reading taken after it; else it holds to the reset", async () => {
  const clock = { now: HIT_AT };
  let reading = null;
  const probed = [];
  const caps = createUsageCapTracker({
    now: () => clock.now,
    probe: (runtime) => { probed.push(runtime); return reading; },
    recheckIntervalMs: 60_000,
  });
  caps.set("codex", STALE_RESET_AT);
  assert.equal(caps.cappedUntil("codex"), STALE_RESET_AT);

  // No reading, an unusable reading, and a usable reading older than
  // the cap all keep it.
  clock.now += 60_000;
  assert.equal(await caps.recheck("codex"), false);
  reading = { usable: false, observedAt: clock.now };
  assert.equal(await caps.recheck("codex"), false);
  reading = { usable: true, observedAt: HIT_AT - 1 };
  assert.equal(await caps.recheck("codex"), false);
  assert.equal(caps.cappedUntil("codex"), STALE_RESET_AT);

  // A usable reading after the cap clears it.
  reading = { usable: true, observedAt: clock.now };
  assert.equal(await caps.recheck("codex"), true);
  assert.equal(caps.cappedUntil("codex"), null);
  assert.deepEqual(probed, ["codex", "codex", "codex", "codex"]);

  // With no probe the cap still lifts at its own reset.
  const plain = createUsageCapTracker({ now: () => clock.now });
  plain.set("codex", clock.now + 1_000);
  assert.equal(await plain.recheck("codex"), false);
  clock.now += 1_000;
  assert.equal(plain.cappedUntil("codex"), null);
});

test("apply overlays the cap and re-checks at most once per interval", async () => {
  const clock = { now: HIT_AT };
  let calls = 0;
  const caps = createUsageCapTracker({
    now: () => clock.now,
    probe: () => { calls += 1; return { usable: false, observedAt: clock.now }; },
    recheckIntervalMs: 60_000,
  });
  const report = { clients: { codex: { binary: true, auth: true, available: true, state: "yes" } } };
  caps.set("codex", STALE_RESET_AT);
  const capped = caps.apply(report);
  assert.equal(capped.clients.codex.cappedUntil, STALE_RESET_AT);
  assert.equal(capped.clients.codex.available, false);
  assert.equal(calls, 0, "no re-check right after the hit");
  clock.now += 60_000;
  caps.apply(report);
  caps.apply(report);
  await new Promise((r) => setImmediate(r));
  assert.equal(calls, 1, "one re-check per interval");
});

test("a stale codex cap no longer holds a queued job once live usage shows codex usable", async () => {
  const clock = { now: HIT_AT };
  const live = { reading: { usable: false, observedAt: HIT_AT } };
  const caps = createUsageCapTracker({
    now: () => clock.now,
    probe: (runtime) => (runtime === "codex" ? live.reading : null),
    recheckIntervalMs: 60_000,
  });
  const base = discoverLocalCapabilities({
    env: { PATH: "/usr/bin:/bin", HOME: tmpdir(), OPENAI_API_KEY: "fixture-openai-key" },
    binaryAvailable: () => true,
    fileExists: () => false,
  });
  // The node service's heartbeat report: live discovery with caps overlaid.
  const report = () => sanitizeRuntimeCapabilities(caps.apply(base));

  const d = createJobDispatcher({ path: ":memory:", now: () => clock.now });
  seedDeckKey(d, DECK_ID);
  try {
    const token = await d.createEnrolmentToken({ nodeId: "vps" });
    const pull = createPullNode({
      dispatcher: d,
      nodeId: "vps",
      enrolmentToken: token.enrolmentToken,
      enrol: {
        capabilities: ["read", "write"], labels: { host: "vps" }, os: "linux/x64",
        runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: report(),
      },
      snapshot: () => ({ runtimeCapabilities: report(), runnerVersion: PROTOCOL_VERSION }),
      setIntervalFn: () => ({ unref() {} }),
      clearIntervalFn: () => {},
    });
    await pull.enrol();

    // A codex run hit the usage limit; the record says capped for a day.
    caps.set("codex", STALE_RESET_AT);
    await pull.heartbeatNow();
    const job = {
      contractVersion: "2.0.0", id: "job-stale-cap-1", clientId: "codex", prompt: "do the thing",
      mode: "readonly", deckId: DECK_ID, workspace: { path: "/tmp" }, wakeTarget: "wake-1",
    };
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    const waiting = await d.status({ principal: { ownerId: "owner-1" }, jobId: job.id });
    assert.equal(waiting.status, "queued");
    assert.match(waiting.reason, /codex: usage limited \(capped\) until/);
    assert.equal(await pull.claimNext(), null, "the cap holds while live usage is still limited");

    // Still limited a minute later: the re-check keeps the cap.
    clock.now += 60_000;
    live.reading = { usable: false, observedAt: clock.now };
    assert.equal(await caps.recheck("codex"), false);
    await pull.heartbeatNow();
    assert.equal(await pull.claimNext(), null);

    // The box now sees Codex usable, long before the recorded reset.
    clock.now += 60_000;
    live.reading = { usable: true, observedAt: clock.now };
    assert.equal(await caps.recheck("codex"), true);
    await pull.heartbeatNow();
    assert.ok(clock.now < STALE_RESET_AT);
    const node = await d.getNode({ nodeId: "vps" });
    assert.equal(node.runtimeCapabilities.clients.codex.cappedUntil, undefined);
    const claim = await pull.claimNext();
    assert.equal(claim?.jobId, job.id, "the queued codex job starts instead of waiting on the old record");
  } finally { d.close(); }
});
