// A node's usage-limit cap is re-checked against live provider usage:
// once a live reading taken after the cap shows the client usable, the
// cap drops and queued jobs for that client start again instead of
// waiting on an old "usage limited until" record.

import assert from "node:assert/strict";
import { chmodSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { discoverLocalCapabilities, sanitizeRuntimeCapabilities } from "../src/adapters.js";
import { createJobDispatcher } from "../src/jobs.js";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";
import {
  claudeLoginFingerprint,
  codexLoginFingerprint,
  codexUsableFromRateLimits,
  createUsageCapTracker,
  cursorLoginFingerprint,
  metaLoginFingerprint,
  readCodexUsage,
  readLoginFingerprint,
  shortLoginFingerprint,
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

// -- login-bound caps (NOT-1541) --------------------------------------------

const fpCodex = (account, plan = "plus") => codexLoginFingerprint({
  tokens: { account_id: account, access_token: "SECRET_CODEX_TOKEN" }, plan_type: plan,
});
const fpClaude = (account, dir = "/cfg/claude-a") => claudeLoginFingerprint(
  { account_id: account, org_id: "org-1", token: "SECRET_CLAUDE_TOKEN" }, dir,
);
const fpCursor = (user, plan = "pro") => cursorLoginFingerprint({ user_id: user, plan, apiKey: "SECRET_CURSOR_KEY" });
const fpMuse = (key) => metaLoginFingerprint(key);

test("login fingerprints are hashes of ids/plan only — stable per login, changing with account, plan or key", () => {
  assert.match(fpCodex("acct-a"), /^codex:[0-9a-f]{16}$/);
  assert.equal(fpCodex("acct-a"), fpCodex("acct-a"));
  assert.notEqual(fpCodex("acct-a"), fpCodex("acct-b"), "different Codex account");
  assert.notEqual(fpCodex("acct-a", "plus"), fpCodex("acct-a", "team"), "different Codex plan");
  assert.equal(codexLoginFingerprint({ tokens: { access_token: "SECRET_CODEX_TOKEN" } }), null, "no readable identity");

  assert.match(fpClaude("acct-a"), /^claude:[0-9a-f]{16}$/);
  assert.notEqual(fpClaude("acct-a"), fpClaude("acct-b"));
  assert.notEqual(fpClaude("acct-a", "/cfg/a"), fpClaude("acct-a", "/cfg/b"), "different CLAUDE_CONFIG_DIR");
  assert.equal(claudeLoginFingerprint(null, null), null);
  assert.ok(claudeLoginFingerprint(null, "/cfg/only-dir"), "config dir alone still identifies the login location");

  assert.match(fpCursor("user-a"), /^cursor:[0-9a-f]{16}$/);
  assert.notEqual(fpCursor("user-a"), fpCursor("user-b"));
  assert.notEqual(fpCursor("user-a", "pro"), fpCursor("user-a", "free"), "different Cursor plan");
  assert.equal(cursorLoginFingerprint({}), null);

  assert.match(fpMuse("meta-key-a"), /^muse:[0-9a-f]{16}$/);
  assert.notEqual(fpMuse("meta-key-a"), fpMuse("meta-key-b"));
  assert.equal(metaLoginFingerprint(""), null);
  assert.equal(metaLoginFingerprint(null), null);

  assert.equal(shortLoginFingerprint(fpCodex("acct-a")), fpCodex("acct-a").slice(0, 13));
  assert.equal(shortLoginFingerprint(null), "none");
});

test("readLoginFingerprint reads each runtime locally and never surfaces a secret", async () => {
  const home = mkdtempSync(join(tmpdir(), "agent-runner-login-home-"));
  mkdirSync(join(home, ".codex"), { recursive: true });
  const codexAuth = {
    tokens: { account_id: "acct-a", access_token: "SECRET_CODEX_TOKEN", refresh_token: "SECRET_REFRESH" },
    plan_type: "plus",
  };
  writeFileSync(join(home, ".codex", "auth.json"), JSON.stringify(codexAuth));
  assert.equal(readLoginFingerprint("codex", { env: { HOME: home } }), fpCodex("acct-a"));
  assert.equal(
    readLoginFingerprint("codex", { env: { HOME: home, CODEX_HOME: join(home, ".codex") } }),
    fpCodex("acct-a"),
  );

  const seen = [];
  const claudeStatus = { account_id: "acct-a", org_id: "org-1", token: "SECRET_CLAUDE_TOKEN" };
  const execClaude = (bin, args, opts) => {
    seen.push([bin, args, opts.env.CLAUDE_CONFIG_DIR]);
    return JSON.stringify(claudeStatus);
  };
  const claudeFp = readLoginFingerprint("claude", {
    env: { HOME: home, AGENT_RUNNER_CLAUDE_CONFIG_DIR: "/cfg/claude-a" },
    execFileSyncFn: execClaude,
  });
  assert.equal(claudeFp, fpClaude("acct-a"));
  assert.deepEqual(seen, [["claude", ["auth", "status", "--json"], "/cfg/claude-a"]]);
  assert.ok(!claudeFp.includes("SECRET_CLAUDE_TOKEN") && !claudeFp.includes("acct-a"));

  const execCursor = (bin, args) => {
    assert.deepEqual([bin, args], ["cursor-agent", ["status", "--format", "json"]]);
    return JSON.stringify({ user_id: "user-a", plan: "pro", apiKey: "SECRET_CURSOR_KEY" });
  };
  assert.equal(readLoginFingerprint("cursor", { env: { HOME: home }, execFileSyncFn: execCursor }), fpCursor("user-a"));

  // Muse/Ember: env key wins; otherwise the Muse auth file's Meta key.
  assert.equal(
    readLoginFingerprint("muse", { env: { HOME: home, META_API_KEY: "meta-secret-key" } }),
    fpMuse("meta-secret-key"),
  );
  mkdirSync(join(home, ".config", "muse"), { recursive: true });
  writeFileSync(join(home, ".config", "muse", "auth.json"), JSON.stringify({
    providers: { muse: { api_key: "SECRET_MUSE_KEY" }, meta: { api_key: "meta-file-key" } },
  }));
  assert.equal(readLoginFingerprint("muse", { env: { HOME: home } }), fpMuse("meta-file-key"));
  assert.equal(readLoginFingerprint("muse", { env: { HOME: mkdtempSync(join(tmpdir(), "agent-runner-login-empty-")) } }), null);
  assert.equal(readLoginFingerprint("bogus", { env: { HOME: home } }), null);
});

test("a codex cap recorded under login A no longer blocks claimNext once the fingerprint reads login B", async () => {
  const clock = { now: HIT_AT };
  const loginA = fpCodex("acct-a");
  const loginB = fpCodex("acct-b");
  let current = loginA;
  const logs = [];
  let probeCalls = 0;
  const caps = createUsageCapTracker({
    now: () => clock.now,
    nodeId: "vps",
    loginFor: () => current,
    // Live usage still says limited: login change alone clears the cap,
    // and exactly one fresh probe runs for the new login.
    probe: () => { probeCalls += 1; return { usable: false, observedAt: clock.now }; },
    recheckIntervalMs: 60_000,
    log: (line) => logs.push(line),
  });
  const base = discoverLocalCapabilities({
    env: { PATH: "/usr/bin:/bin", HOME: tmpdir(), OPENAI_API_KEY: "fixture-openai-key" },
    binaryAvailable: () => true,
    fileExists: () => false,
  });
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

    caps.set("codex", STALE_RESET_AT, { login: loginA, nodeId: "vps" });
    assert.deepEqual(caps.cap("codex"), {
      resetAt: STALE_RESET_AT, setAt: HIT_AT, nodeId: "vps", login: loginA,
    });
    await pull.heartbeatNow();
    const stored = await d.getNode({ nodeId: "vps" });
    assert.equal(stored.runtimeCapabilities.clients.codex.cappedUntil, STALE_RESET_AT);
    assert.equal(stored.runtimeCapabilities.clients.codex.capLogin, loginA, "the report carries the cap's login");

    const job = {
      contractVersion: "2.0.0", id: "job-login-change-1", clientId: "codex", prompt: "do the thing",
      mode: "readonly", deckId: DECK_ID, workspace: { path: "/tmp" }, wakeTarget: "wake-1",
    };
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    assert.equal(await pull.claimNext(), null, "login A's cap blocks while the fingerprint is A");

    // The owner switches Codex to login B: the next report drops the cap.
    current = loginB;
    const after = caps.apply(base);
    assert.equal(after.clients.codex.cappedUntil, undefined, "cap absent from the next apply(report)");
    assert.equal(after.clients.codex.capLogin, undefined);
    assert.equal(caps.cappedUntil("codex"), null);
    assert.equal(caps.cap("codex"), null);
    assert.equal(probeCalls, 1, "one fresh live-usage probe where one exists");
    assert.ok(
      logs.some((line) => line.startsWith("usage cap on codex cleared: login changed (")
        && line.includes(`${shortLoginFingerprint(loginA)} -> ${shortLoginFingerprint(loginB)}`)),
      `log line names the login change: ${logs.join(" | ")}`,
    );

    await pull.heartbeatNow();
    const claim = await pull.claimNext();
    assert.equal(claim?.jobId, job.id, "login B is not blocked by login A's cap");
  } finally { d.close(); }
});

test("a login change clears caps for claude, codex, cursor and muse; an unchanged login keeps them", () => {
  const cases = [
    ["claude", fpClaude("acct-a"), fpClaude("acct-b")],
    ["codex", fpCodex("acct-a"), fpCodex("acct-b")],
    ["cursor", fpCursor("user-a"), fpCursor("user-b")],
    ["muse", fpMuse("meta-key-a"), fpMuse("meta-key-b")],
  ];
  for (const [runtime, loginA, loginB] of cases) {
    const clock = { now: HIT_AT };
    let current = loginA;
    const logs = [];
    let probeCalls = 0;
    const caps = createUsageCapTracker({
      now: () => clock.now,
      nodeId: "vps",
      loginFor: () => current,
      probe: runtime === "codex" ? () => { probeCalls += 1; return { usable: true, observedAt: clock.now }; } : null,
      log: (line) => logs.push(line),
    });
    const report = { clients: { [runtime]: { binary: true, auth: true, available: true, state: "yes" } } };
    caps.set(runtime, STALE_RESET_AT, { login: loginA, nodeId: "vps" });

    // Unchanged login: kept in the report and in cappedUntil.
    const kept = caps.apply(report);
    assert.equal(kept.clients[runtime].cappedUntil, STALE_RESET_AT, `${runtime}: unchanged login keeps the cap in apply`);
    assert.equal(kept.clients[runtime].capLogin, loginA, `${runtime}: capLogin reported`);
    assert.equal(caps.cappedUntil(runtime), STALE_RESET_AT, `${runtime}: unchanged login keeps cappedUntil`);

    // Changed login: dropped everywhere, log line names it.
    current = loginB;
    const cleared = caps.apply(report);
    assert.equal(cleared.clients[runtime].cappedUntil, undefined, `${runtime}: login change clears the report cap`);
    assert.equal(caps.cappedUntil(runtime), null, `${runtime}: login change clears cappedUntil`);
    assert.ok(logs.some((l) => l.includes(`usage cap on ${runtime} cleared: login changed`)), `${runtime}: log line`);
    if (runtime === "codex") assert.equal(probeCalls, 1, "codex: one fresh probe on login change");
  }
});

test("with an unchanged login the cap holds until resetAt or a post-setAt usable live reading; a null fingerprint keeps today's behavior", async () => {
  const clock = { now: HIT_AT };
  const loginA = fpCodex("acct-a");
  let reading = { usable: false, observedAt: HIT_AT };
  const caps = createUsageCapTracker({
    now: () => clock.now,
    nodeId: "vps",
    loginFor: () => loginA,
    probe: () => reading,
    recheckIntervalMs: 0,
  });
  caps.set("codex", STALE_RESET_AT, { login: loginA, nodeId: "vps" });
  // Unusable live reading: holds.
  clock.now += 60_000;
  reading = { usable: false, observedAt: clock.now };
  assert.equal(await caps.recheck("codex"), false);
  assert.equal(caps.cappedUntil("codex"), STALE_RESET_AT);
  // Usable reading observed after setAt: clears (#109 rule unchanged).
  reading = { usable: true, observedAt: clock.now };
  assert.equal(await caps.recheck("codex"), true);
  assert.equal(caps.cappedUntil("codex"), null);

  // Unchanged login and no usable reading: lifts only at resetAt.
  const held = createUsageCapTracker({ now: () => clock.now, loginFor: () => fpClaude("acct-a"), nodeId: "vps" });
  held.set("claude", clock.now + 1_000, { login: fpClaude("acct-a"), nodeId: "vps" });
  assert.equal(held.cappedUntil("claude"), clock.now + 1_000);
  clock.now += 1_000;
  assert.equal(held.cappedUntil("claude"), null, "lifts at resetAt");

  // No reader configured: a report client's own current fingerprint
  // still clears a cap recorded on the previous login.
  const hinted = createUsageCapTracker({ now: () => HIT_AT, nodeId: "vps" });
  hinted.set("codex", STALE_RESET_AT, { login: loginA, nodeId: "vps" });
  const hintApplied = hinted.apply({ clients: { codex: {
    binary: true, auth: true, available: true, state: "yes", loginFingerprint: fpCodex("acct-b"),
  } } });
  assert.equal(hinted.cappedUntil("codex"), null, "report fingerprint B clears login A's cap");
  assert.equal(hintApplied.clients.codex.cappedUntil, undefined);

  // Either fingerprint null: today's behavior (login change cannot clear).
  const nullCases = [
    // stored login null, current login present
    { stored: null, current: () => fpCodex("acct-b") },
    // stored login present, current login unreadable
    { stored: loginA, current: () => null },
    // both null
    { stored: null, current: () => null },
  ];
  for (const { stored, current: loginFor } of nullCases) {
    const c = { now: HIT_AT };
    const tracker = createUsageCapTracker({ now: () => c.now, loginFor, nodeId: "vps" });
    tracker.set("codex", STALE_RESET_AT, { login: stored, nodeId: "vps" });
    assert.equal(tracker.cappedUntil("codex"), STALE_RESET_AT, "null fingerprint keeps the cap");
    const applied = tracker.apply({ clients: { codex: { binary: true, auth: true, available: true, state: "yes" } } });
    assert.equal(applied.clients.codex.cappedUntil, STALE_RESET_AT);
  }
});

test("no fingerprint, cap record or log line contains a token, API key or auth.json secret field", async () => {
  const secrets = ["SECRET_CODEX_TOKEN", "SECRET_REFRESH", "SECRET_CLAUDE_TOKEN", "SECRET_CURSOR_KEY", "SECRET_CLAIM", "meta-secret-key"];
  const jwtPayload = Buffer.from(JSON.stringify({
    account_id: "acct-a", plan_type: "plus", secret_claim: "SECRET_CLAIM",
  })).toString("base64url");
  const codexAuth = {
    tokens: {
      account_id: "acct-a", access_token: "SECRET_CODEX_TOKEN", refresh_token: "SECRET_REFRESH",
      id_token: `header.${jwtPayload}.signature`,
    },
  };
  const fp = codexLoginFingerprint(codexAuth);
  assert.ok(fp, "account id readable from auth.json");
  assert.equal(fp, fpCodex("acct-a"));

  const clock = { now: HIT_AT };
  let current = fp;
  const logs = [];
  const caps = createUsageCapTracker({
    now: () => clock.now,
    nodeId: "vps",
    loginFor: (runtime) => (runtime === "codex" ? current : null),
    log: (line) => logs.push(line),
  });
  caps.set("codex", STALE_RESET_AT, { login: fp, nodeId: "vps" });
  const applied = caps.apply({ clients: { codex: { binary: true, auth: true, available: true, state: "yes" } } });
  const recordJson = JSON.stringify({ fp, cap: caps.cap("codex"), applied });
  for (const secret of secrets) assert.ok(!recordJson.includes(secret), `record must not contain ${secret}`);

  current = fpCodex("acct-b");
  caps.apply({ clients: { codex: { binary: true, auth: true, available: true, state: "yes" } } });
  assert.ok(logs.length > 0);
  for (const secret of secrets) {
    assert.ok(!logs.join("\n").includes(secret), `log must not contain ${secret}`);
    assert.ok(!recordJson.includes(secret));
  }
  assert.match(logs[0], /login changed/);

  // Sanitizer drops a smuggled secret-shaped fingerprint entirely.
  const view = sanitizeRuntimeCapabilities({
    clients: {
      codex: {
        binary: true, auth: true, state: "unknown", reason: "unknown: capped until 2026-12-26T00:00:00.000Z",
        cappedUntil: STALE_RESET_AT, capLogin: "SECRET_CODEX_TOKEN", loginFingerprint: "codex:SECRET_CODEX_TOKEN",
      },
    },
    meta: { available: false, source: null },
  });
  assert.ok(!JSON.stringify(view).includes("SECRET_CODEX_TOKEN"));
  assert.equal(view.clients.codex.capLogin, undefined);
  assert.equal(view.clients.codex.loginFingerprint, undefined);
});

test("LocalWorker: a login change clears its local cap so claimNext delegates again", async () => {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-worker-login-"));
  const loginA = fpCodex("acct-a");
  const loginB = fpCodex("acct-b");
  let current = loginA;
  const logs = [];
  const usageLimited = [];
  let pullClaims = 0;
  const firstClaim = {
    jobId: "job-worker-1", attemptId: "attempt-1", fencingToken: 1, ownerId: "owner-1",
    job: { id: "job-worker-1", prompt: "do it", mode: "readonly", workspace: { path: root } },
  };
  const pull = {
    nodeId: "vps",
    async claimNext() { pullClaims += 1; return pullClaims === 1 ? firstClaim : { jobId: "job-next" }; },
    async heartbeatNow() { return {}; },
    async complete() { return { status: "failed" }; },
    async appendLog() { return {}; },
    async appendArtifact() { return {}; },
  };
  const adapter = {
    runtime: "codex",
    async run(spec, { onEvent }) {
      onEvent({ runtime: "codex", kind: "error", text: "You've hit your usage limit. Please try again at 11:43 PM." });
      return { exitCode: 1, stderrTail: "You've hit your usage limit. Please try again at 11:43 PM.\n", stdoutTail: "" };
    },
  };
  const worker = createLocalWorker({
    pullNode: pull,
    adapter,
    workspaces: [root],
    scratchRoot: join(root, "scratch"),
    now: () => HIT_AT,
    loginFingerprintFor: () => current,
    log: (line) => logs.push(line),
    onRuntimeUsageLimited: (runtime, resetAt, reason, info) => usageLimited.push([runtime, resetAt, info]),
    setIntervalFn: () => ({ unref() {} }),
    clearIntervalFn: () => {},
    cancelPollMs: 0,
  });

  const outcome = await worker.runNext();
  assert.equal(outcome.failure?.code, "usage_limited");
  assert.equal(outcome.failure?.capLogin, loginA, "the structured failure carries the cap login");
  assert.equal(usageLimited[0]?.[2]?.login, loginA);
  assert.equal(usageLimited[0]?.[2]?.nodeId, "vps");

  const claimsBefore = pullClaims;
  assert.equal(await worker.claimNext(), null, "local cap blocks claimNext under login A");
  assert.equal(pullClaims, claimsBefore, "the pull node is not even asked under login A");

  current = loginB;
  const claim = await worker.claimNext();
  assert.equal(claim?.jobId, "job-next", "login B clears the local cap");
  assert.ok(logs.some((l) => l.includes("usage cap on codex cleared: login changed")), logs.join(" | "));
});
