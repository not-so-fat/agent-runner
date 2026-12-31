// NOT-1820: jobs may declare `requires: ["tool:browser"]`. A node whose
// startup worker-MCP file carries an allowed `browser` entry advertises
// `tool:browser`; only requesting edit jobs on such a node get the browser
// MCP server and its six tool permissions. Missing/malformed files leave
// the node running without the capability.

import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import * as adapters from "../src/adapters.js";
import { validateJobV2 } from "../src/contract.js";
import { eligibility } from "../src/eligibility.js";
import { createJobDispatcher } from "../src/jobs.js";
import { PROTOCOL_VERSION } from "../src/protocol.js";
import * as service from "../src/service.js";
import { seedDeckKey } from "./seed-deck-key.mjs";

// Namespace imports for the NOT-1820 additions (BROWSER_EDIT_TOOLS,
// nodeWorkerMcpSkillServers): on the pre-feature base these are undefined
// and the assertions below fail as behavior, not as a module import error,
// so the red-first run against the base demonstrates the missing behavior.
const {
  buildLaunchPlan,
  capabilityStringsForView,
  discoverLocalCapabilities,
} = adapters;
const BROWSER_EDIT_TOOLS = adapters.BROWSER_EDIT_TOOLS;

const DECK = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const BROWSER_COMMAND = "/usr/bin/browser-mcp";
const SIX = [
  "browser_navigate", "browser_resize", "browser_wait_for",
  "browser_take_screenshot", "browser_snapshot", "browser_close",
];

function workerMcpDir(contents) {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-worker-mcp-"));
  const file = join(dir, "worker-mcp-servers.json");
  writeFileSync(file, typeof contents === "string" ? contents : JSON.stringify(contents));
  return { dir, file };
}

function validFile() {
  return {
    browser: {
      command: BROWSER_COMMAND,
      tools: { edit: [...SIX], readonly: [] },
    },
  };
}

function discoveryEnv(file, { allowed = "browser", extra = {} } = {}) {
  return {
    PATH: "/usr/bin:/bin",
    HOME: "/home/fixture",
    ANTHROPIC_API_KEY: "fixture-anthropic-key",
    RUNNER_WORKER_MCP_SERVERS_FILE: file,
    RUNNER_WORKER_MCP_ALLOWED_NAMES: allowed,
    ...extra,
  };
}

function discover(file, opts) {
  return discoverLocalCapabilities({
    env: discoveryEnv(file, opts),
    binaryAvailable: () => true,
  });
}

function report(overrides = {}) {
  const client = (providers) => ({
    binary: true, auth: true, available: true,
    provider: providers[0], providers, state: "yes", reason: "yes: signed in",
  });
  return {
    clients: {
      claude: client(["anthropic"]), codex: client(["openai"]),
      cursor: client(["cursor"]), muse: client(["meta"]),
    },
    meta: { available: false, source: null, provider: null },
    ember: false,
    ...overrides,
  };
}

function node(overrides = {}) {
  return {
    nodeId: "node-1",
    labels: { host: "vps" },
    kind: "local-vps",
    state: "active",
    available: true,
    draining: false,
    capabilities: ["read", "write"],
    runnerVersion: PROTOCOL_VERSION,
    runtimeCapabilities: report(),
    ...overrides,
  };
}

const browserJob = (overrides = {}) => ({
  id: "job-browser-1",
  clientId: "claude",
  mode: "edit",
  model: "claude-opus-4-1",
  requires: ["tool:browser"],
  ...overrides,
});

test("a valid allowed browser entry advertises tool:browser without publishing its command", () => {
  assert.deepEqual(BROWSER_EDIT_TOOLS ? [...BROWSER_EDIT_TOOLS] : BROWSER_EDIT_TOOLS, SIX);
  const { dir, file } = workerMcpDir(validFile());
  try {
    const view = discover(file);
    assert.deepEqual(view.tools, ["browser"]);
    assert.ok(capabilityStringsForView(view).has("tool:browser"));
    assert.ok(!JSON.stringify(view).includes(BROWSER_COMMAND), "the local command never enters the published report");
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("missing, malformed, relative-path, or not-allowed worker MCP files leave the node without tool:browser", () => {
  const missing = workerMcpDir(validFile());
  try {
    const gone = discover(join(missing.dir, "absent.json"));
    assert.equal(gone.tools, undefined);
    assert.equal(capabilityStringsForView(gone).has("tool:browser"), false);

    const malformed = workerMcpDir("{not json");
    try {
      const bad = discover(malformed.file);
      assert.equal(bad.tools, undefined, "malformed JSON advertises nothing but still discovers");
      assert.equal(bad.clients.claude.state, "yes");
    } finally { rmSync(malformed.dir, { recursive: true, force: true }); }

    const relative = discover("worker-mcp-servers.json");
    assert.equal(relative.tools, undefined, "a relative file path is not read");

    const notAllowed = discover(missing.file, { allowed: "other" });
    assert.equal(notAllowed.tools, undefined, "browser must be in the allowed names");

    const noCommand = workerMcpDir({ browser: { tools: { edit: [...SIX], readonly: [] } } });
    try {
      assert.equal(discover(noCommand.file).tools, undefined, "an entry without a command is malformed");
    } finally { rmSync(noCommand.dir, { recursive: true, force: true }); }
  } finally { rmSync(missing.dir, { recursive: true, force: true }); }
});

test("submit accepts requires:[tool:browser] (schema, validator, stored job) and rejects unknown requirements", () => {
  const root = join(new URL("..", import.meta.url).pathname);
  const schema = JSON.parse(readFileSync(join(root, "contract/job.schema.json"), "utf8"));
  assert.ok(schema.properties?.requires?.items, "the schema carries a requires property");
  assert.deepEqual(schema.properties.requires.items.enum, ["tool:browser", "os", "arch", "container", "xcode"], "the published schema closes requires to the browser pilot plus the node-report capability names (NOT-1832)");

  const { dir, file } = workerMcpDir(validFile());
  void file;
  try {
    const vector = JSON.parse(readFileSync(join(root, "contract/vectors/leader-browser-edit.json"), "utf8"));
    assert.deepEqual(vector.job.requires, ["tool:browser"]);
    assert.deepEqual(validateJobV2(vector.job), { ok: true, errors: [], code: null });

    for (const bad of [["tool:unknown"], ["browser"], ["tool:browser", "tool:browser"], "tool:browser", [], [42]]) {
      const verdict = validateJobV2({ ...vector.job, id: `bad-${JSON.stringify(bad)}`, requires: bad });
      assert.equal(verdict.ok, false, JSON.stringify(bad));
      assert.equal(verdict.code, "invalid_job");
      assert.ok(verdict.errors.some((e) => e.includes("requires")), verdict.errors.join("; "));
    }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("an incapable node answers never naming tool:browser (even with unknown sign-in); a capable node is eligible", () => {
  const incapable = eligibility(browserJob(), node());
  assert.equal(incapable.ok, false);
  assert.equal(incapable.kind, "never");
  assert.match(incapable.reason, /tool:browser/);

  const unknownIncapable = node({
    runtimeCapabilities: report({
      clients: {
        claude: {
          binary: true, auth: false, available: false, provider: null, providers: [],
          state: "unknown", reason: "unknown: probe timed out",
        },
      },
    }),
  });
  const unknownVerdict = eligibility(browserJob(), unknownIncapable);
  assert.equal(unknownVerdict.ok, false);
  assert.match(unknownVerdict.reason, /tool:browser/);

  const capableReport = node({ runtimeCapabilities: report({ tools: ["browser"] }) });
  assert.deepEqual(eligibility(browserJob(), capableReport), { ok: true });
  const capableList = node({ capabilities: ["read", "write", "tool:browser"] });
  assert.deepEqual(eligibility(browserJob(), capableList), { ok: true });
  assert.deepEqual(eligibility(browserJob({ requires: undefined }), node()), { ok: true },
    "a job without the requirement is unaffected on an incapable node");
});

test("dispatcher submit refuses a browser job unschedulable naming tool:browser until the node advertises it", async () => {
  const d = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000 });
  seedDeckKey(d, DECK);
  try {
    await d.enrollNode({
      nodeId: "node-1", capabilities: ["read", "write"], labels: { host: "vps" },
      runnerVersion: PROTOCOL_VERSION, runtimeCapabilities: report(),
    });
    const job = {
      contractVersion: "2.0.0", id: "job-browser-submit", clientId: "claude",
      prompt: "drive the browser", mode: "edit", deckId: DECK,
      workspace: { path: "/tmp" }, requires: ["tool:browser"],
    };
    await assert.rejects(
      d.submit({ principal: { ownerId: "owner-1" }, job: structuredClone(job) }),
      (error) => error.code === "unschedulable" && /tool:browser/.test(error.message),
    );
    assert.deepEqual(await d.list({ principal: { ownerId: "owner-1" } }), []);

    await d.heartbeatNode({
      nodeId: "node-1", runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: report({ tools: ["browser"] }),
    });
    const accepted = await d.submit({ principal: { ownerId: "owner-1" }, job: structuredClone(job) });
    assert.equal(accepted.status, "queued");
    const stored = (await d.list({ principal: { ownerId: "owner-1" } }))[0];
    assert.deepEqual(stored.job.requires, ["tool:browser"], "requires is carried on the stored job");
    const claim = await d.claimNext({ nodeId: "node-1" });
    assert.equal(claim.jobId, job.id, "the capable node claims the requesting job");
  } finally { d.close(); }
});

async function skillServerFor(file, job) {
  assert.equal(typeof service.nodeWorkerMcpSkillServers, "function",
    "the node exposes browser attachment via nodeWorkerMcpSkillServers");
  const factories = service.nodeWorkerMcpSkillServers(discoveryEnv(file));
  assert.equal(factories.length, 1);
  return factories[0]({
    job, claim: {}, jobId: job.id, workspaceRoot: "/workspaces/fixture", deckId: DECK,
  });
}

const launchSpec = (runtime, mode, extraMcpServers) => ({
  runtime, prompt: "drive the browser", mode, workspaceRoot: "/workspaces/fixture",
  scratchDir: "/tmp/scratch-fixture", jobId: "job-browser-1", extraMcpServers,
});

test("effective launch config: requesting edit jobs get the browser command and six permissions (Claude allowedTools, Codex approval pins)", async () => {
  const parentEnv = { PATH: "/usr/bin:/bin", HOME: "/home/fixture" };
  // Direct control on pre-existing launch surfaces: a hand-built browser
  // server (no tools declaration) on an edit launch gets the six.
  const direct = buildLaunchPlan(
    launchSpec("claude", "edit", [{ name: "browser", command: BROWSER_COMMAND }]), { parentEnv });
  const directAllowed = direct.argv[direct.argv.indexOf("--allowedTools") + 1].split(",");
  for (const tool of SIX) assert.ok(directAllowed.includes(`mcp__browser__${tool}`), `direct: mcp__browser__${tool} allowed`);

  const { dir, file } = workerMcpDir(validFile());
  try {
    const server = await skillServerFor(file, browserJob());
    assert.deepEqual(server, {
      name: "browser", command: BROWSER_COMMAND,
      tools: { edit: SIX, readonly: [] },
    });

    const claude = buildLaunchPlan(launchSpec("claude", "edit", [server]), { parentEnv });
    // Claude carries its MCP config by scratch file path in argv (never
    // inline JSON — the config may carry credentials); the canonical
    // { mcpServers } shape materialized to that file is plan.mcpConfig.
    assert.equal(claude.claudeMcpConfigPath, "/tmp/scratch-fixture/claude-mcp-config.json");
    assert.ok(claude.argv.includes(`--mcp-config=${claude.claudeMcpConfigPath}`));
    const mcpConfig = claude.mcpConfig;
    assert.equal(mcpConfig.mcpServers.browser.command, BROWSER_COMMAND);
    assert.equal(mcpConfig.mcpServers.browser.tools, undefined, "the tools declaration never enters the client MCP config");
    const allowed = claude.argv[claude.argv.indexOf("--allowedTools") + 1].split(",");
    for (const tool of SIX) assert.ok(allowed.includes(`mcp__browser__${tool}`), `mcp__browser__${tool} allowed`);

    const codex = buildLaunchPlan(launchSpec("codex", "edit", [server]), { parentEnv });
    assert.ok(codex.argv.includes(`mcp_servers.browser.command=${JSON.stringify(BROWSER_COMMAND)}`));
    for (const tool of SIX) {
      assert.ok(codex.argv.includes(`mcp_servers.browser.tools.${tool}.approval_mode="approve"`), `${tool} approval pin`);
    }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("no requirement or readonly mode leaves the browser and its permissions absent", async () => {
  const { dir, file } = workerMcpDir(validFile());
  try {
    assert.equal(await skillServerFor(file, browserJob({ requires: undefined })), null);
    assert.equal(await skillServerFor(file, browserJob({ mode: "readonly" })), null);

    const parentEnv = { PATH: "/usr/bin:/bin", HOME: "/home/fixture" };
    const browserServer = { name: "browser", command: BROWSER_COMMAND, tools: { edit: [...SIX], readonly: [] } };
    // Even if a browser entry reaches a readonly launch spec directly, no
    // browser permission is granted in readonly mode.
    const claudeReadonly = buildLaunchPlan(launchSpec("claude", "readonly", [browserServer]), { parentEnv });
    const allowed = claudeReadonly.argv[claudeReadonly.argv.indexOf("--allowedTools") + 1];
    assert.ok(!allowed.includes("mcp__browser__"), "readonly Claude gets no browser tools");
    const codexReadonly = buildLaunchPlan(launchSpec("codex", "readonly", [browserServer]), { parentEnv });
    assert.ok(!codexReadonly.argv.some((a) => a.includes("mcp_servers.browser.tools.")), "readonly Codex gets no browser approval pins");

    const plain = buildLaunchPlan(launchSpec("claude", "edit", []), { parentEnv });
    assert.ok(!plain.argv.some((a) => a.includes("browser")), "an edit job without the requirement gets no browser at all");
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("a browser entry whose tools are not exactly the six edit tools with an empty readonly list never advertises tool:browser and attaches nothing", () => {
  const entry = (tools) => ({ browser: { command: BROWSER_COMMAND, ...(tools === undefined ? {} : { tools }) } });
  const variants = [
    ["missing tools", entry(undefined)],
    ["missing edit list", entry({ readonly: [] })],
    ["missing readonly list", entry({ edit: [...SIX] })],
    ["edit subset", entry({ edit: SIX.slice(0, 5), readonly: [] })],
    ["edit superset naming an extra tool", entry({ edit: [...SIX, "browser_evil"], readonly: [] })],
    ["edit naming a substituted tool", entry({ edit: [...SIX.slice(0, 5), "browser_evil"], readonly: [] })],
    ["edit with a duplicate", entry({ edit: [...SIX.slice(0, 5), SIX[0]], readonly: [] })],
    ["edit not a list", entry({ edit: "browser_navigate", readonly: [] })],
    ["readonly non-empty", entry({ edit: [...SIX], readonly: ["browser_snapshot"] })],
  ];
  // Control: the exact contract advertises (and therefore this test goes
  // red on a base that advertises nothing, or accepts any valid names).
  const control = workerMcpDir(validFile());
  try {
    assert.ok(capabilityStringsForView(discover(control.file)).has("tool:browser"),
      "control: the exact six-edit/empty-readonly entry advertises tool:browser");
  } finally { rmSync(control.dir, { recursive: true, force: true }); }

  assert.equal(typeof service.nodeWorkerMcpSkillServers, "function",
    "the node exposes browser attachment via nodeWorkerMcpSkillServers");
  for (const [label, contents] of variants) {
    const { dir, file } = workerMcpDir(contents);
    try {
      const view = discover(file);
      assert.equal(view.tools, undefined, `${label}: no tools advertised`);
      assert.equal(capabilityStringsForView(view).has("tool:browser"), false,
        `${label}: tool:browser is not advertised`);
      assert.equal(service.nodeWorkerMcpSkillServers(discoveryEnv(file)).length, 0,
        `${label}: no browser skill server is attached`);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  }
});

test("launch permissions follow the exact browser contract, never a declared edit list naming other tools", () => {
  const parentEnv = { PATH: "/usr/bin:/bin", HOME: "/home/fixture" };
  const server = (tools) => ({ name: "browser", command: BROWSER_COMMAND, tools });
  const claudeAllowed = (srv) => {
    const plan = buildLaunchPlan(launchSpec("claude", "edit", [srv]), { parentEnv });
    return plan.argv[plan.argv.indexOf("--allowedTools") + 1];
  };
  const codexPins = (srv) => buildLaunchPlan(launchSpec("codex", "edit", [srv]), { parentEnv })
    .argv.filter((a) => a.includes("mcp_servers.browser.tools."));

  // Control: the exact contract grants the six.
  const allowed = claudeAllowed(server({ edit: [...SIX], readonly: [] }));
  for (const tool of SIX) assert.ok(allowed.includes(`mcp__browser__${tool}`), `control: ${tool} allowed`);
  assert.equal(codexPins(server({ edit: [...SIX], readonly: [] })).length, 6, "control: six codex pins");

  for (const [label, tools] of [
    ["edit naming an extra tool", { edit: [...SIX, "browser_evil"], readonly: [] }],
    ["edit naming a substituted tool", { edit: [...SIX.slice(0, 5), "browser_evil"], readonly: [] }],
    ["edit subset", { edit: SIX.slice(0, 5), readonly: [] }],
    ["readonly non-empty", { edit: [...SIX], readonly: ["browser_snapshot"] }],
  ]) {
    assert.ok(!claudeAllowed(server(tools)).includes("mcp__browser__"), `${label}: claude gets no browser tools`);
    assert.deepEqual(codexPins(server(tools)), [], `${label}: codex gets no browser approval pins`);
  }
});
