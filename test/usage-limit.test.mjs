// Usage-limit handling: a client that reports its quota is exhausted
// (recorded Codex fixture, 2026-12-23 18:30 PT) must fail the job with
// the distinct `usage_limited` code carrying the client's own error
// text (never a systemd footer line), and the node must mark that
// client capped until the parsed reset so eligibility/claim skip it
// until then.

import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import * as failure from "../src/failure.js";
import { createLaunchAdapter, discoverLocalCapabilities, parseRuntimeLine, sanitizeRuntimeCapabilities } from "../src/adapters.js";
import { eligibility } from "../src/eligibility.js";
import { createJobDispatcher } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";

const FIXTURE_PATH = new URL("./fixtures/codex-usage-limit-events.jsonl", import.meta.url).pathname;
const fixtureText = readFileSync(FIXTURE_PATH, "utf8");

// Local wall-clock moments for the recorded incident: hit at 18:30:43,
// Codex says try again at 10:43 PM the same day.
const HIT_AT = new Date(2026, 11, 23, 18, 30, 43).getTime();
const RESET_AT = new Date(2026, 11, 23, 22, 43, 0).getTime();

test("codex usage-limit fixture parses to a structured error event carrying the reset time", () => {
  const lines = fixtureText.split("\n").filter(Boolean);
  const events = lines.flatMap((line) => parseRuntimeLine("codex", line));
  const errors = events.filter((e) => e.kind === "error");
  assert.ok(errors.length >= 1, "fixture error line becomes an error event");
  assert.match(errors.at(-1).text, /hit your usage limit/);
  assert.match(errors.at(-1).text, /try again at 10:43 PM/);
});

test("usageLimitFromText extracts the client error text and parses the reset time from the fixture", () => {
  const hit = failure.usageLimitFromText(fixtureText, { now: HIT_AT });
  assert.ok(hit, "fixture is recognised as a usage-limit failure");
  assert.equal(hit.text, "You've hit your usage limit. Please try again at 10:43 PM.");
  assert.equal(hit.resetAt, RESET_AT);
});

test("parseUsageLimitReset handles ISO, relative and epoch forms, and returns null when none is given", () => {
  const parse = failure.parseUsageLimitReset;
  assert.equal(typeof parse, "function");
  assert.equal(parse("You've hit your usage limit. Try again at 2026-12-24T06:43:00Z.", HIT_AT), Date.UTC(2026, 11, 24, 6, 43, 0));
  assert.equal(parse("Rate limit exceeded. Please retry in 2 hours.", HIT_AT), HIT_AT + 2 * 3_600_000);
  assert.equal(parse("You've hit your usage limit.", HIT_AT), null);
  // A clock time already past today rolls to tomorrow, never into the past.
  const past = parse("try again at 9:00 AM", HIT_AT);
  assert.equal(past, new Date(2026, 11, 24, 9, 0, 0).getTime());
});

test("non-error stdout (tool output, agent messages, bare limit wording) never classifies as usage_limited", () => {
  assert.equal(typeof failure.usageLimitFromStructuredText, "function");
  assert.equal(typeof failure.structuredErrorEventText, "function");
  const probes = [
    // Codex command_execution output mentioning a rate limit (with a
    // retry clock another parser might mistake for a reset time).
    JSON.stringify({ type: "item.completed", item: { type: "command_execution", command: "apply rate limit per client", aggregated_output: "apply rate limit per client, retry at 10:00", exit_code: 1 } }),
    // Agent message text, not an error event.
    JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: "memory limit exceeded; please try again at 10:43 PM" } }),
    JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: "context window limit reached" } }),
    // A non-error JSON line carrying a message field.
    JSON.stringify({ type: "assistant", message: { content: [{ type: "text", text: "You've hit your usage limit. Please try again at 10:43 PM." }] } }),
    // Plain tool-output / bare-wording lines.
    "grep: too many requests handler",
    "memory limit exceeded",
    "context window limit reached",
    "apply rate limit per client, retry at 10:00",
  ];
  for (const line of probes) {
    assert.equal(failure.usageLimitFromStructuredText(line, { now: HIT_AT }), null, `structured scan ignores: ${line}`);
    assert.equal(failure.usageLimitFromText(line, { now: HIT_AT }), null, `stderr scan ignores: ${line}`);
    assert.equal(failure.structuredErrorEventText(line), null, `not a structured error event: ${line}`);
  }
});

test("structured error events and plain stderr still classify as usage_limited", () => {
  assert.equal(typeof failure.usageLimitFromStructuredText, "function");
  const fromFixture = failure.usageLimitFromStructuredText(fixtureText, { now: HIT_AT });
  assert.ok(fromFixture, "fixture error events classify from the structured scan");
  assert.equal(fromFixture.text, "You've hit your usage limit. Please try again at 10:43 PM.");
  assert.equal(fromFixture.resetAt, RESET_AT);
  const fromStderr = failure.usageLimitFromText("Error: Rate limit exceeded. Please retry in 2 hours.", { now: HIT_AT });
  assert.ok(fromStderr, "plain stderr rate-limit error classifies");
  assert.equal(fromStderr.resetAt, HIT_AT + 2 * 3_600_000);
  // A structured error event nested as error.message (turn.failed shape).
  const turnFailed = JSON.stringify({ type: "turn.failed", error: { message: "You've hit your usage limit. Please try again at 10:43 PM." } });
  assert.equal(failure.structuredErrorEventText(turnFailed), "You've hit your usage limit. Please try again at 10:43 PM.");
});

test("lastFailureLine ignores systemd footer lines", () => {
  const line = failure.lastFailureLine("real error\nMemory swap peak: 0B\n");
  assert.equal(line, "real error");
  assert.equal(failure.lastFailureLine("Memory swap peak: 0B\n"), null);
});

test("sanitizeRuntimeCapabilities preserves cappedUntil and reports the capped client unavailable", () => {
  const view = sanitizeRuntimeCapabilities({
    clients: {
      codex: {
        binary: true, auth: true, available: true, provider: "openai", providers: ["openai"],
        state: "unknown", reason: "unknown: capped until 2026-12-23T22:43:00.000Z", cappedUntil: RESET_AT,
      },
    },
    meta: { available: false, source: null },
  });
  assert.equal(view.clients.codex.cappedUntil, RESET_AT);
  assert.equal(view.clients.codex.available, false);
});

test("eligibility: a capped client waits (not_now) until its reset, then is eligible again", () => {
  const node = {
    nodeId: "node-1", labels: { host: "vps" }, state: "active", available: true, draining: false,
    capabilities: ["read", "write"], runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: {
      clients: {
        codex: {
          binary: true, auth: true, available: false, provider: "openai", providers: ["openai"],
          state: "unknown", reason: "unknown: capped until 2026-12-23T22:43:00.000Z", cappedUntil: RESET_AT,
        },
      },
      meta: { available: false, source: null, provider: null }, ember: false,
    },
  };
  const codexJob = { clientId: "codex", model: null };
  const during = eligibility(codexJob, node, { now: () => HIT_AT });
  assert.equal(during.ok, false);
  assert.equal(during.kind, "not_now", "capped is a wait, not a permanent block");
  assert.match(during.reason, /codex: usage limited \(capped\) until/);
  const after = eligibility(codexJob, node, { now: () => RESET_AT + 1 });
  assert.equal(after.ok, true, "the cap lifts at the reset time");
});

function submitJob(overrides = {}) {
  const job = {
    contractVersion: "2.0.0",
    id: "job-usage-1",
    clientId: "codex",
    prompt: "do the thing",
    mode: "readonly",
    deckId: "7eb62206-f3a3-44d1-99e5-8f40b39be084",
    workspace: { path: "/tmp" },
    wakeTarget: "wake-1",
    ...overrides,
  };
  for (const field of ["idempotencyKey", "owner", "accountId", "profileId", "constraints", "resumeAffinity", "outbox", "callback", "requiredScopes", "grantId", "createdAt", "weight"]) {
    delete job[field];
  }
  if (job.workspace && job.workspace.repository === undefined && job.workspace.path !== undefined) {
    job.workspace = { path: job.workspace.path };
  }
  return job;
}

async function rig({ adapter, runtime = "codex", nowHolder }) {
  const root = mkdtempSync(join(tmpdir(), "agent-runner-usage-"));
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const d = createJobDispatcher({ path: ":memory:", now: () => nowHolder.now });
  seedDeckKey(d, "7eb62206-f3a3-44d1-99e5-8f40b39be084");
  const allCapabilities = discoverLocalCapabilities({
    env: {
      PATH: "/usr/bin:/bin", HOME: root,
      ANTHROPIC_API_KEY: "fixture-anthropic-key",
      OPENAI_API_KEY: "fixture-openai-key",
      CURSOR_API_KEY: "fixture-cursor-key",
      META_API_KEY: "fixture-meta-key",
    },
    binaryAvailable: () => true,
    fileExists: () => false,
  });
  const token = await d.createEnrolmentToken({ nodeId: "node-1" });
  const intervals = { setIntervalFn: () => ({ unref() {} }), clearIntervalFn: () => {} };
  const pull = createPullNode({
    dispatcher: d,
    nodeId: "node-1",
    enrolmentToken: token.enrolmentToken,
    enrol: {
      capabilities: ["read", "write"],
      labels: { host: "vps" },
      os: "linux/x64",
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: allCapabilities,
    },
    snapshot: () => ({ runtimeCapabilities: allCapabilities, runnerVersion: PROTOCOL_VERSION }),
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
  });
  await pull.enrol();
  const usageLimited = [];
  const worker = createLocalWorker({
    pullNode: pull,
    adapter,
    dispatcher: d,
    workspaces: [root],
    scratchRoot: join(root, "scratch"),
    grantReferences: { "grant-1": "grant-ref-1" },
    now: () => nowHolder.now,
    onRuntimeUsageLimited: (runtime_, resetAt, reason) => usageLimited.push([runtime_, resetAt, reason]),
    setIntervalFn: intervals.setIntervalFn,
    clearIntervalFn: intervals.clearIntervalFn,
    cancelPollMs: 1_000,
  });
  return { root, workspace, d, worker, pull, usageLimited };
}

test("a codex usage-limit run fails usage_limited with the client text, caps codex on the node, and claim skips it until the reset", async () => {
  const nowHolder = { now: HIT_AT };
  // Stub Codex binary replaying the recorded fixture on stdout, then a
  // systemd-run style footer on stderr, exiting 1 (the observed shape).
  const root0 = mkdtempSync(join(tmpdir(), "agent-runner-usage-stub-"));
  const stubBin = join(root0, "stub-codex.mjs");
  writeFileSync(stubBin, [
    `#!${process.execPath}`,
    'import { readFileSync, writeSync } from "node:fs";',
    `writeSync(1, readFileSync(${JSON.stringify(FIXTURE_PATH)}, "utf8"));`,
    'writeSync(2, "Memory swap peak: 0B\\n");',
    "process.exit(1);",
    "",
  ].join("\n"));
  chmodSync(stubBin, 0o755);
  const launch = createLaunchAdapter("codex", {
    parentEnv: { PATH: "/usr/bin:/bin", HOME: root0, OPENAI_API_KEY: "fixture-openai-key" },
  });
  const adapter = {
    runtime: "codex",
    buildLaunch: (spec) => launch.buildLaunch({ ...spec, binary: stubBin }),
    run: (spec, options) => launch.run({ ...spec, binary: stubBin }, options),
  };
  const { workspace, d, worker, pull, usageLimited } = await rig({ adapter, nowHolder });
  try {
    const job = submitJob({ workspace: { path: workspace, ref: "local" } });
    await d.submit({ principal: { ownerId: "owner-1" }, job });

    const outcome = await worker.runNext();
    assert.equal(outcome.status, "failed");
    assert.equal(outcome.failure?.code, "usage_limited");
    assert.match(outcome.reason, /^usage_limited: You've hit your usage limit\. Please try again at 10:43 PM\./);
    assert.ok(!outcome.reason.includes("Memory swap peak"), "the systemd footer never becomes the reason");
    assert.deepEqual(usageLimited.map(([runtime_, resetAt]) => [runtime_, resetAt]), [["codex", RESET_AT]]);

    const stored = await d.status({ principal: { ownerId: "owner-1" }, jobId: job.id });
    assert.equal(stored.failure?.code, "usage_limited");
    assert.match(stored.reason, /^usage_limited:/);

    // The node record now shows codex capped until the reset.
    const nodeAfter = await d.getNode({ nodeId: "node-1" });
    assert.equal(nodeAfter.runtimeCapabilities.clients.codex.cappedUntil, RESET_AT);
    assert.equal(nodeAfter.runtimeCapabilities.clients.codex.available, false);
    assert.match(nodeAfter.runtimeCapabilities.clients.codex.reason, /capped until/);

    // A follow-up codex job waits (queued, not blocked/gone) and the
    // capped node cannot claim it.
    const job2 = submitJob({
      id: "job-usage-2", idempotencyKey: "idem-usage-2", createdAt: 1_700_000_001_000,
      workspace: { path: workspace, ref: "local" },
    });
    await d.submit({ principal: { ownerId: "owner-1" }, job: job2 });
    const waiting = await d.status({ principal: { ownerId: "owner-1" }, jobId: job2.id });
    assert.equal(waiting.status, "queued");
    assert.match(waiting.reason, /usage limited \(capped\)/);
    assert.equal(await pull.claimNext(), null, "claim skips the capped client");

    // Past the reset the same node may claim it again.
    nowHolder.now = RESET_AT + 1;
    const claim = await pull.claimNext();
    assert.equal(claim.jobId, job2.id);
  } finally { d.close(); }
});

test("a usage-limit error without a reset time caps the client for the default backoff", async () => {
  const nowHolder = { now: HIT_AT };
  const adapter = {
    runtime: "claude",
    async run(spec, { onEvent }) {
      onEvent({ runtime: "claude", kind: "error", text: "You've reached your usage limit. Please try again later." });
      return { exitCode: 1, stderrTail: "Memory swap peak: 0B\n", stdoutTail: "" };
    },
  };
  const { workspace, d, worker, usageLimited } = await rig({ adapter, runtime: "claude", nowHolder });
  try {
    const job = submitJob({
      clientId: "claude", workspace: { path: workspace, ref: "local" },
    });
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    const outcome = await worker.runNext();
    assert.equal(outcome.status, "failed");
    assert.equal(outcome.failure?.code, "usage_limited");
    assert.match(outcome.reason, /usage limit/);
    const expectedReset = HIT_AT + failure.USAGE_LIMIT_DEFAULT_BACKOFF_MS;
    assert.deepEqual(usageLimited.map(([runtime_, resetAt]) => [runtime_, resetAt]), [["claude", expectedReset]]);
    const nodeAfter = await d.getNode({ nodeId: "node-1" });
    assert.equal(nodeAfter.runtimeCapabilities.clients.claude.cappedUntil, expectedReset);
  } finally { d.close(); }
});

test("a failed codex run whose stdout only mentions limits in tool/agent output stays adapter_exit and does not cap codex", async () => {
  const nowHolder = { now: HIT_AT };
  const probeStdout = [
    JSON.stringify({ type: "item.completed", item: { type: "command_execution", command: "apply rate limit per client", aggregated_output: "apply rate limit per client, retry at 10:00", exit_code: 1 } }),
    JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: "memory limit exceeded" } }),
    "grep: too many requests handler",
  ].join("\n") + "\n";
  const adapter = {
    runtime: "codex",
    async run(spec, { onEvent }) {
      onEvent({ runtime: "codex", kind: "tool", text: "apply rate limit per client, retry at 10:00" });
      onEvent({ runtime: "codex", kind: "message", text: "context window limit reached" });
      return { exitCode: 1, stderrTail: "real cli exploded\nMemory swap peak: 0B\n", stdoutTail: probeStdout };
    },
  };
  const { workspace, d, worker, usageLimited } = await rig({ adapter, nowHolder });
  try {
    const job = submitJob({
      id: "job-usage-neg-1", idempotencyKey: "idem-usage-neg-1",
      workspace: { path: workspace, ref: "local" },
    });
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    const outcome = await worker.runNext();
    assert.equal(outcome.status, "failed");
    assert.equal(outcome.failure?.code, "adapter_exit", "tool/message mentions do not become usage_limited");
    assert.match(outcome.reason, /real cli exploded/, "the real error is the reason");
    assert.ok(!outcome.reason.includes("usage limit"), "no irrelevant limit wording in the reason");
    assert.deepEqual(usageLimited, [], "the client is not capped");
    const nodeAfter = await d.getNode({ nodeId: "node-1" });
    assert.equal(nodeAfter.runtimeCapabilities.clients.codex.cappedUntil ?? null, null);
  } finally { d.close(); }
});

test("a generic failed run prefers the last structured error event over the stderr footer", async () => {
  const nowHolder = { now: HIT_AT };
  const adapter = {
    runtime: "cursor",
    async run(spec, { onEvent }) {
      onEvent({ runtime: "cursor", kind: "error", text: "provider exploded spectacularly" });
      return { exitCode: 1, stderrTail: "some noise\nMemory swap peak: 0B\n", stdoutTail: "" };
    },
  };
  const { workspace, d, worker } = await rig({ adapter, runtime: "cursor", nowHolder });
  try {
    const job = submitJob({
      id: "job-usage-3", idempotencyKey: "idem-usage-3", clientId: "cursor",
      workspace: { path: workspace, ref: "local" },
    });
    await d.submit({ principal: { ownerId: "owner-1" }, job });
    const outcome = await worker.runNext();
    assert.equal(outcome.status, "failed");
    assert.equal(outcome.failure?.code, "adapter_exit");
    assert.match(outcome.reason, /provider exploded spectacularly/);
    assert.ok(!outcome.reason.includes("Memory swap peak"));
  } finally { d.close(); }
});
