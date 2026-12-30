// Node Deck MCP endpoint fixture matrix: a fake streamable-HTTP Deck MCP
// on loopback that accepts a bearer grant (Authorization, mcp-session-id
// follow-ups, x-agent-deck-* scope headers, GRANT_REQUIRED /
// RESOURCE_OUT_OF_SCOPE envelopes), driven through the production node
// wiring (src/service.js) and LocalWorker. No real accounts, no live
// services, no local agent-deck binary anywhere.

import { test } from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { createJobDispatcher } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import { buildLaunchPlan, createLaunchAdapter, discoverLocalCapabilities } from "../src/adapters.js";
import { createLinuxBudget } from "../src/linux-budget.js";
import { createDeckMcpClient, normalizeDeckMcpUrl, resolveNodeDeckEndpoint } from "../private/mcp-endpoint.js";
import { nodeDeckOptions, nodeSkillServers, runNodeService, startDispatcherService } from "../src/service.js";
import { createDeckKeyStore } from "../private/standing-keys.js";

const DECK_ID = GOLDEN_VECTORS.deckReadonlyJob.deckId.replace(/^deck-/, "");
const DECK_B_CLAIM = "22222222-3333-4444-8555-666666666666";
const CLAIM_KEY_A = "adg-claim-key-A-do-not-log";
const CLAIM_KEY_B = "adg-claim-key-B-do-not-log";
const CLAIM_KEY_WINS = "adg-claim-wins-do-not-log";
const CLAIM_KEY_ROT_OLD = "adg-rotate-old-do-not-log";
const CLAIM_KEY_ROT_NEW = "adg-rotate-new-do-not-log";
const TOKEN_A = "node-grant-A-do-not-log";
const TOKEN_WRONG = "wrong-grant-do-not-log";
// Compatible node report (see jobs.test.mjs): fixture nodes enrol
// with a capability report and the current runnerVersion — with a
// spawnFn double the service reports no view unless a
// capabilityDiscovery override supplies one, as production probes do.
const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
  env: {
    PATH: "/usr/bin:/bin",
    HOME: "/home/fixture",
    ANTHROPIC_API_KEY: "fixture-anthropic-key",
    OPENAI_API_KEY: "fixture-openai-key",
    CURSOR_API_KEY: "fixture-cursor-key",
  },
  binaryAvailable: () => true,
  fileExists: () => false,
});
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// Healthy fresh headroom sampler double (NOT-1728): production
// dispatchers require-sample admission, and these fixtures drive launches
// through spawnFn doubles that host figures must not govern — so node
// services here report (and gate on) a healthy sample instead of the
// host OS sampler, whenever the host happens to be loaded/refusing.
const healthyHeadroomSampler = ({ runningJobIds = [] } = {}) => ({
  contract: "runner.fleet.headroom.v1",
  observedAt: Date.now(),
  load1: 0.8,
  cpuCount: 4,
  availableMemoryMiB: 4096,
  swapUsedMiB: 0,
  runningJobIds: [...runningJobIds],
  accounts: [{ clientId: "claude", accountId: null, status: "active", resetAt: null }],
});
const RUNTIMES = ["claude", "codex", "cursor", "muse"];

function writeTokenFile(dir, token, mode = 0o600) {
  const path = join(dir, "deck-grant");
  writeFileSync(path, `${token}\n`);
  chmodSync(path, mode);
  return path;
}

test("node Deck entry: bearer-free loopback by default, claim key as an env-template bearer when a claim carries one", () => {
  const url = "http://127.0.0.1:1110/mcp";
  const headers = {
    "x-agent-deck-deck-id": "${AGENT_DECK_ID}",
    "x-agent-deck-workspace": "${AGENT_DECK_WORKSPACE_ROOT}",
  };
  const env = { AGENT_RUNNER_DECK_MCP_URL: url };
  for (const runtime of RUNTIMES) {
    const [local] = nodeSkillServers(runtime, env);
    for (const deckId of ["planner", "12345678-1234-1234-1234-123456789abc"]) {
      assert.deepEqual(local({ deckId, workspaceRoot: "/workspaces/fixture" }),
        { name: "agent-deck", url, headers }, `${runtime} ${deckId}`);
    }
    // The legacy Claude-only variable still names the same single endpoint.
    const [legacy] = nodeSkillServers(runtime, { AGENT_RUNNER_CLAUDE_MCP_URL: url });
    assert.deepEqual(legacy({ deckId: "planner", workspaceRoot: "/workspaces/fixture" }),
      { name: "agent-deck", url, headers }, `${runtime} legacy alias`);
    // With a key on the claim: same entry plus the bearer template. The
    // key comes only from the claim — a stale `token` on the endpoint
    // object is ignored (no claim key means a bearer-free entry).
    const remote = "http://vps-fixture.tail0000.ts.net:1110/mcp";
    const granted = nodeSkillServers(runtime, null, { url: remote, token: TOKEN_WRONG })[0];
    assert.deepEqual(granted({ deckId: "planner", workspaceRoot: "/workspaces/fixture" }),
      { name: "agent-deck", url: remote, headers }, `${runtime} stale endpoint token ignored`);
    const server = granted({ deckId: "planner", workspaceRoot: "/workspaces/fixture", claim: { deckKey: TOKEN_A } });
    assert.deepEqual(server, {
      name: "agent-deck",
      url: remote,
      headers: { Authorization: "Bearer ${AGENT_DECK_RUN_TOKEN}", ...headers },
    }, `${runtime} granted`);
    assert.ok(!JSON.stringify(server).includes(TOKEN_A), `${runtime} entry never embeds the grant`);
    // Every client accepts the granted entry; the claim key lands only in the child env.
    const opts = nodeDeckOptions(runtime, { url: remote });
    assert.equal(opts.deckRunToken, undefined, `${runtime} node options carry no configured Deck token`);
    const plan = buildLaunchPlan({
      runtime,
      jobId: "job-fixture-1",
      prompt: "Read the deck.",
      mode: "readonly",
      workspaceRoot: "/workspaces/fixture",
      scratchDir: "/tmp/scratch-fixture",
      deckId: "planner",
      deck: { ...opts.deck, deckId: "planner", runToken: TOKEN_A },
      extraMcpServers: [opts.skillServers[0]({ deckId: "planner", workspaceRoot: "/workspaces/fixture", claim: { deckKey: TOKEN_A } })],
    }, { parentEnv: { PATH: "/usr/bin:/bin", HOME: "/home/fixture" } });
    assert.equal(plan.env.AGENT_DECK_RUN_TOKEN, TOKEN_A, runtime);
    const surface = JSON.stringify({ argv: plan.argv, mcpConfig: plan.mcpConfig, mcpCommands: plan.mcpCommands ?? null });
    assert.ok(!surface.includes(TOKEN_A), `${runtime} argv/config carry no grant`);
    if (runtime === "claude") {
      assert.ok(plan.argv.includes("--mcp-config=/tmp/scratch-fixture/claude-mcp-config.json"), "claude config travels by scratch file path");
      assert.ok(!plan.argv.join(" ").includes("Authorization"), "claude argv carries no Authorization header");
    }
    if (runtime === "codex") {
      assert.ok(plan.argv.includes('mcp_servers.agent-deck.bearer_token_env_var="AGENT_DECK_RUN_TOKEN"'));
    } else {
      assert.ok(surface.includes("Bearer ${AGENT_DECK_RUN_TOKEN}"), `${runtime} carries the bearer template`);
    }
  }
  // No endpoint configured: no Deck server at all, even when the retired
  // port-2211 worker variable or stdio Deck settings are present.
  for (const runtime of RUNTIMES) {
    assert.deepEqual(nodeSkillServers(runtime, {
      AGENT_DECK_URL: "https://deck.example.test",
      AGENT_DECK_MCP_COMMAND: "deck-mcp",
      AGENT_DECK_WORKER_MCP_URL: "http://100.64.1.2:2211/mcp",
    }), [], runtime);
  }
  assert.deepEqual(nodeDeckOptions("claude", null), {});
});

test("node Deck endpoint config: URL normalization, the ignored key-file variable, and the claim-key clear-text guard, sanitized", () => {
  const root = tempRoot("endpoint");
  try {
    assert.equal(resolveNodeDeckEndpoint({}), null);
    assert.equal(resolveNodeDeckEndpoint({ AGENT_DECK_WORKER_MCP_URL: "http://100.64.1.2:2211/mcp" }), null, "retired variable is ignored");
    assert.deepEqual(resolveNodeDeckEndpoint({ AGENT_RUNNER_DECK_MCP_URL: "http://127.0.0.1:1110/mcp" }),
      { url: "http://127.0.0.1:1110/mcp", token: null });
    // The retired per-node key-file variable is ignored: never opened,
    // never validated — missing, empty and group-readable files all
    // resolve exactly like no variable at all.
    const missing = join(root, "missing");
    assert.equal(resolveNodeDeckEndpoint({ AGENT_RUNNER_DECK_MCP_TOKEN_FILE: missing }), null, "key-file variable without an endpoint is ignored, not refused");
    const looseDir = join(root, "loose");
    mkdirSync(looseDir);
    const loose = writeTokenFile(looseDir, TOKEN_A, 0o644);
    const emptyDir = join(root, "empty");
    mkdirSync(emptyDir);
    const empty = writeTokenFile(emptyDir, "");
    for (const ignored of [missing, loose, empty]) {
      assert.deepEqual(
        resolveNodeDeckEndpoint({ AGENT_RUNNER_DECK_MCP_URL: "http://127.0.0.1:1110/mcp", AGENT_RUNNER_DECK_MCP_TOKEN_FILE: ignored }),
        { url: "http://127.0.0.1:1110/mcp", token: null },
        `ignored key file ${ignored} yields a bearer-free endpoint`,
      );
    }
    for (const [raw, href] of [
      ["http://vps-fixture.tail0000.ts.net:1110/mcp", "http://vps-fixture.tail0000.ts.net:1110/mcp"],
      ["vps-fixture.tail0000.ts.net:1110", "http://vps-fixture.tail0000.ts.net:1110/mcp"],
      ["http://100.116.11.42:1110", "http://100.116.11.42:1110/mcp"],
      ["http://[fd7a:115c:a1e0::5]:1110/mcp", "http://[fd7a:115c:a1e0::5]:1110/mcp"],
      ["http://127.0.0.1:1110/mcp", "http://127.0.0.1:1110/mcp"],
      ["https://deck.example.test/mcp", "https://deck.example.test/mcp"],
    ]) {
      assert.deepEqual(
        resolveNodeDeckEndpoint({ AGENT_RUNNER_DECK_MCP_URL: raw, AGENT_RUNNER_DECK_MCP_TOKEN_FILE: missing }),
        { url: href, token: null },
        raw,
      );
    }
    const refuse = (env, pattern, label) => assert.throws(
      () => resolveNodeDeckEndpoint(env),
      (error) => {
        assert.match(error.message, pattern, label);
        assert.ok(!error.message.includes(TOKEN_A), `${label}: never echoes the grant`);
        return true;
      },
      label,
    );
    // Endpoint shape: path /mcp, no userinfo, query or fragment (now at
    // startup normalization for every endpoint, key or no key).
    refuse({ AGENT_RUNNER_DECK_MCP_URL: `http://100.64.1.2:1110/mcp?token=${TOKEN_A}` }, /query/, "query");
    refuse({ AGENT_RUNNER_DECK_MCP_URL: "http://user:pw@100.64.1.2:1110/mcp" }, /credentials/, "userinfo");
    refuse({ AGENT_RUNNER_DECK_MCP_URL: "http://100.64.1.2:1110/api" }, /path/, "path");
    // Plain http to a public or LAN host resolves at startup (the key
    // has not arrived yet); it is refused per job, before any request,
    // whenever the claim carries a key.
    for (const [url, label] of [
      ["http://deck.example.test:1110/mcp", "public http"],
      ["http://192.168.1.10:1110/mcp", "LAN http"],
    ]) {
      assert.deepEqual(resolveNodeDeckEndpoint({ AGENT_RUNNER_DECK_MCP_URL: url }),
        { url, token: null }, `${label} resolves at startup`);
      const opts = nodeDeckOptions("claude", { url });
      assert.throws(
        () => opts.deckPreflightFor({ claim: { deckKey: TOKEN_A }, deckId: "planner", workspaceRoot: "/workspaces/fixture" }),
        (error) => {
          assert.match(error.message, /neither loopback nor a tailnet/, label);
          assert.ok(!error.message.includes(TOKEN_A), `${label}: never echoes the claim key`);
          return true;
        },
        `${label} claim key`,
      );
    }
    // The URL normalizer no longer pins the retired worker port.
    assert.equal(normalizeDeckMcpUrl("100.64.1.2").href, "http://100.64.1.2/mcp");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

function envelope(res, status, message) {
  const body = { jsonrpc: "2.0", error: { code: -32001, message }, id: null };
  res.writeHead(status, {
    "Content-Type": "application/json",
    ...(status === 401 ? { "WWW-Authenticate": "Bearer" } : {}),
  });
  res.end(JSON.stringify(body));
}

/**
 * Fake Deck MCP behind a bearer: each token is a grant for one deck.
 * tokens: Map<token, {label, deckId, workspaceRoot, playbookId, body, expired?}>
 */
async function startGrantDeckFixture(tokens) {
  const records = [];
  const sessions = new Map();
  const deletedSessions = [];
  let counter = 0;
  const fixture = { mode: "ok", records, sessions, deletedSessions, port: null, url: null };
  const labelFor = (token) => tokens.get(token)?.label ?? (token ? "unknown" : "none");
  const server = createServer(async (req, res) => {
    const url = new URL(req.url, "http://fixture.invalid");
    let raw = "";
    for await (const chunk of req) raw += chunk;
    let body = null;
    try { body = raw ? JSON.parse(raw) : null; } catch { body = null; }
    const auth = /^Bearer (.+)$/.exec(req.headers.authorization ?? "")?.[1] ?? null;
    const record = {
      method: req.method,
      path: url.pathname,
      query: url.search,
      rpc: body?.method ?? null,
      tokenLabel: labelFor(auth),
      deckHeader: req.headers["x-agent-deck-deck-id"] ?? null,
      workspaceHeader: req.headers["x-agent-deck-workspace"] ?? null,
      sessionId: req.headers["mcp-session-id"] ?? null,
    };
    records.push(record);
    if (url.pathname === "/health") {
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ status: "ok", listener: "grant", liveSessions: sessions.size }));
    }
    if (url.pathname !== "/mcp") return envelope(res, 404, "NOT_FOUND");
    if (fixture.mode === "redirect" && record.rpc === "initialize") {
      res.writeHead(302, { Location: "http://127.0.0.1:9/mcp" });
      return res.end();
    }
    if (fixture.mode === "delay-init" && record.rpc === "initialize") await sleep(500);
    const grant = auth ? tokens.get(auth) : null;
    const session = record.sessionId ? sessions.get(record.sessionId) : null;

    if (req.method === "DELETE") {
      if (session) deletedSessions.push(record.sessionId);
      sessions.delete(record.sessionId);
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end("{}");
    }
    if (req.method !== "POST") return envelope(res, 405, "METHOD_NOT_ALLOWED");

    if (record.rpc === "initialize") {
      if (!grant || grant.expired) return envelope(res, 401, "GRANT_REQUIRED");
      if (record.deckHeader && record.deckHeader !== grant.deckId) return envelope(res, 403, "RESOURCE_OUT_OF_SCOPE");
      if (record.workspaceHeader && record.workspaceHeader !== grant.workspaceRoot) return envelope(res, 403, "RESOURCE_OUT_OF_SCOPE");
      const id = `sess-${++counter}`;
      sessions.set(id, { token: auth, deckId: grant.deckId });
      record.issuedSessionId = id;
      res.writeHead(200, { "Content-Type": "application/json", "mcp-session-id": id });
      return res.end(JSON.stringify({
        jsonrpc: "2.0",
        id: body.id,
        result: {
          protocolVersion: "2024-11-05",
          capabilities: { tools: {} },
          serverInfo: { name: "agent-deck-fixture", version: "1.0.0" },
        },
      }));
    }
    if (record.rpc === "notifications/initialized") {
      res.writeHead(202);
      return res.end();
    }
    // Follow-ups: session must exist and carry the same run's bearer.
    if (!session || session.token !== auth) return envelope(res, 401, "GRANT_REQUIRED");
    if (record.rpc === "tools/list") {
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({
        jsonrpc: "2.0",
        id: body.id,
        result: { tools: [{ name: "get_playbook", description: "Read a deck playbook" }] },
      }));
    }
    if (record.rpc === "tools/call") {
      const name = body.params?.name;
      if (name !== "get_playbook") return envelope(res, 403, "PROFILE_DENIED: tool outside the grant profile");
      if (record.deckHeader && record.deckHeader !== grant.deckId) return envelope(res, 403, "RESOURCE_OUT_OF_SCOPE");
      const playbookId = body.params?.arguments?.playbook_id;
      const text = playbookId === grant.playbookId
        ? grant.body
        : `unknown playbook for this deck: ${playbookId}`;
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({
        jsonrpc: "2.0",
        id: body.id,
        result: { content: [{ type: "text", text }], isError: playbookId !== grant.playbookId },
      }));
    }
    return envelope(res, 400, "BAD_REQUEST");
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  fixture.port = server.address().port;
  fixture.url = `http://127.0.0.1:${fixture.port}/mcp`;
  fixture.close = () => new Promise((resolve) => server.close(resolve));
  return fixture;
}

/**
 * Runtime double standing in for the real CLI: consumes the plan's HTTP
 * MCP server exactly as a runtime would (expand the bearer template from
 * the child env, initialize, tools/call get_playbook, DELETE session),
 * writes result.json into the launch cwd, and reports leaks to check.

/**
 * Runtime double standing in for the real CLI: consumes the plan's HTTP
 * MCP server exactly as a runtime would (expand header templates from
 * the child env, initialize, tools/call get_playbook, DELETE session),
 * writes result.json into the launch cwd, and reports leaks to check.
 */
function httpRuntimeDouble({ playbookByDeck, onPlan = null, blockOnSignal = false, barrier = null, seen = null } = {}) {
  return async (plan, helpers) => {
    onPlan?.(plan, helpers);
    const server = plan.mcpConfig?.mcpServers?.["agent-deck"];
    const token = plan.env.AGENT_DECK_RUN_TOKEN ?? null;
    const deckId = plan.env.AGENT_DECK_ID ?? null;
    if (seen) seen.push({ deckId, token, argvHasToken: token ? plan.argv.join(" ").includes(token) : false });
    // Expand ${VAR} header templates from the child env, as a runtime does.
    const headers = { "Content-Type": "application/json", Accept: "application/json, text/event-stream" };
    for (const [key, value] of Object.entries(server.headers ?? {})) {
      headers[key] = value.replace(/\$\{([A-Za-z_][A-Za-z0-9_]*)\}/g, (_, name) => plan.env[name] ?? "");
    }
    let sessionId = null;
    let skillText = null;
    try {
      const init = await fetch(server.url, {
        method: "POST",
        headers,
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "initialize",
          params: { protocolVersion: "2024-11-05", capabilities: {}, clientInfo: { name: "agent-runner", version: "1.0.0" } },
        }),
      });
      sessionId = init.headers.get("mcp-session-id");
      await init.text();
      const follow = { ...headers, "mcp-session-id": sessionId };
      await fetch(server.url, { method: "POST", headers: follow, body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" }) });
      if (barrier) await barrier();
      if (blockOnSignal) {
        await new Promise((resolve) => {
          if (helpers.signal?.aborted) resolve();
          else helpers.signal?.addEventListener?.("abort", resolve, { once: true });
        });
      } else {
        const call = await fetch(server.url, {
          method: "POST",
          headers: follow,
          body: JSON.stringify({ jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "get_playbook", arguments: { playbook_id: playbookByDeck[deckId] } } }),
        });
        const payload = await call.json();
        skillText = payload?.result?.content?.[0]?.text ?? null;
      }
    } finally {
      if (sessionId) {
        await fetch(server.url, {
          method: "DELETE",
          headers: { ...headers, "mcp-session-id": sessionId },
        }).catch(() => {});
      }
    }
    writeFileSync(join(plan.cwd, "result.json"), `${JSON.stringify({
      ok: true,
      deckId,
      skillText,
      argvHasToken: token ? plan.argv.join(" ").includes(token) : false,
      mcpCarriesToken: token ? JSON.stringify(plan.mcpConfig).includes(token) : false,
      mcpHasCommand: "command" in server,
      aborted: Boolean(helpers.signal?.aborted),
    }, null, 2)}\n`);
    return {
      exitCode: helpers.signal?.aborted ? 130 : 0,
      lines: [
        `{"type":"system","subtype":"init","session_id":"session-http-1"}\n`
        + `{"type":"result","subtype":"success","result":"Done.","session_id":"session-http-1"}\n`,
      ],
    };
  };
}

function tempRoot(label) {
  return mkdtempSync(join(tmpdir(), `agent-runner-worker-skill-${label}-`));
}

function makeJob(id, grantId, workspacePath) {
  const g = GOLDEN_VECTORS.deckReadonlyJob;
  return {
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    mode: g.mode,
    deckId: g.deckId.replace(/^deck-/, ""),
    workspace: { path: workspacePath },
    prompt: g.prompt,
    wakeTarget: g.wakeTarget,
    ...(g.resumeSessionId ? { resumeSessionId: g.resumeSessionId } : {}),
  };
}

function makeGrant(id) {
  return { ...structuredClone(GOLDEN_VECTORS.deckReadonlyGrant), id };
}


async function setupGrantWorker({ root, dispatcher, spawnFn, endpoint }) {
  const token = await dispatcher.createEnrolmentToken({ nodeId: "node-mac-1" });
  const pull = createPullNode({
    dispatcher,
    nodeId: "node-mac-1",
    enrolmentToken: token.enrolmentToken,
    enrol: {
      capabilities: ["read", "write"],
      capacity: { totalWeight: 10, availableWeight: 10 },
      labels: { host: "vps" },
      os: "linux/x64",
      runnerVersion: PROTOCOL_VERSION,
      runtimeCapabilities: ALL_RUNTIME_CAPABILITIES,
    },
    snapshot: () => ({ capacity: { totalWeight: 10, availableWeight: 10 } }),
  });
  await pull.enrol();
  const worker = createLocalWorker({
    pullNode: pull,
    adapter: createLaunchAdapter("claude", { spawnFn, parentEnv: { PATH: "/usr/bin:/bin", HOME: root } }),
    dispatcher,
    budget: createLinuxBudget(),
    workspaces: [root],
    scratchRoot: join(root, "scratch"),
    ...nodeDeckOptions("claude", endpoint),
    cancelPollMs: 60_000,
  });
  return { pull, worker };
}

async function submitAndClaim({ dispatcher, pull, job, grant }) {
  await dispatcher.submit({
    principal: { ownerId: "owner-deck-1" },
    job,
    grant,
  });
  const claim = await pull.claimNext();
  assert.ok(claim, `expected a claim for ${job.id}`);
  return claim;
}

async function waitForTerminalStatuses(service, jobs, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  const statuses = {};
  while (Date.now() < deadline) {
    let done = true;
    for (const job of jobs) {
      const record = await service.dispatcher.status({ principal: { ownerId: "owner-deck-1" }, jobId: job.id }).catch(() => null);
      statuses[job.id] = record?.status ?? record?.snapshot?.status ?? null;
      if (!["completed", "failed", "canceled"].includes(statuses[job.id])) done = false;
    }
    if (done) break;
    await sleep(50);
  }
  return statuses;
}

function scanTreeForToken(dir, token) {
  const hits = [];
  const walk = (current) => {
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const path = join(current, entry.name);
      if (entry.isDirectory()) walk(path);
      else if (entry.isFile() && statSync(path).size < 1_000_000 && readFileSync(path, "utf8").includes(token)) hits.push(path);
    }
  };
  if (existsSync(dir)) walk(dir);
  return hits;
}


test("Deck MCP client sends the node grant, binds the job deck, and closes its session", async () => {
  const root = tempRoot("client");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const canonical = realpathSync(workspace);
  const tokens = new Map([[TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: canonical, playbookId: "pb-1", body: "SKILL-A-BODY" }]]);
  const fixture = await startGrantDeckFixture(tokens);
  try {
    const client = createDeckMcpClient({ url: fixture.url, token: TOKEN_A, deckId: DECK_ID, workspaceRoot: canonical });
    await client.verify();
    const sessionId = client.sessionId;
    assert.ok(sessionId);
    assert.deepEqual(await client.listTools(), ["get_playbook"]);
    const result = await client.callTool("get_playbook", { playbook_id: "pb-1" });
    assert.match(result.content[0].text, /SKILL-A-BODY/);
    await client.close();
    await client.close();
    assert.equal(client.closed, true);
    assert.equal(fixture.sessions.size, 0, "session deleted server-side on close");
    assert.deepEqual(fixture.deletedSessions, [sessionId]);
    const init = fixture.records.find((r) => r.rpc === "initialize");
    assert.equal(init.query, "", "grant never in the URL");
    assert.equal(init.tokenLabel, "A");
    assert.equal(init.deckHeader, DECK_ID);
    assert.equal(init.workspaceHeader, canonical);
    assert.equal(fixture.records.find((r) => r.rpc === "tools/call").sessionId, sessionId);

    // A deck outside the grant fails with Deck's own message, sanitized.
    const wrongDeck = createDeckMcpClient({ url: fixture.url, token: TOKEN_A, deckId: "deck-other", workspaceRoot: canonical });
    await assert.rejects(wrongDeck.verify(), (error) => error.code === "deck_mcp_out_of_scope"
      && error.deckMessage === "RESOURCE_OUT_OF_SCOPE" && !error.message.includes(TOKEN_A));
  } finally {
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("production node service with a claim Deck key: launch carries the bearer template, out-of-key deck fails before the CLI", async () => {
  const root = tempRoot("prod");
  const workspace = join(root, "ws-prod");
  mkdirSync(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  const emptyBin = join(root, "empty-bin");
  mkdirSync(emptyBin, { recursive: true });
  const tokens = new Map([[TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: canonicalWorkspace, playbookId: "pb-prod", body: "PROD-SKILL-BODY" }]]);
  const fixture = await startGrantDeckFixture(tokens);
  const plans = [];
  const logs = [];
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: () => {} });
  // Submit requires a stored key (NOT-1433) and the claim carries it;
  // the stored key is TOKEN_A and the fake Deck accepts it for this deck.
  // There is no per-node key file: the claim key is the node's only key.
  seedDeckKey(service.dispatcher, DECK_ID, TOKEN_A);
  const controller = new AbortController();
  let nodePromise = null;
  try {
    const now = Date.now();
    const grant = { ...structuredClone(GOLDEN_VECTORS.deckReadonlyGrant), issuedAt: now, expiresAt: now + 3_600_000 };
    const job = makeJob("job-node-grant-1", grant.id, workspace);
    await service.dispatcher.submit({ principal: { ownerId: "owner-deck-1" }, job, grant });
    nodePromise = runNodeService({
      name: "node-mac-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "state"),
      workspaces: [root],
      pollMs: 25,
      env: {
        HOME: root,
        PATH: emptyBin, // no agent-deck (and no runtime CLI) on PATH
        AGENT_RUNNER_DECK_MCP_URL: fixture.url,
      },
      budget: createLinuxBudget(),
      headroomSampler: healthyHeadroomSampler,
      spawnFn: httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: "pb-prod" }, onPlan: (plan) => plans.push(plan) }),
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: (line) => logs.push(String(line)),
    });
    nodePromise.catch(() => {});
    let statuses = await waitForTerminalStatuses(service, [job]);
    assert.equal(statuses[job.id], "completed");

    assert.equal(plans.length, 1);
    const plan = plans[0];
    const server = plan.mcpConfig.mcpServers["agent-deck"];
    assert.equal(server.command, undefined);
    assert.equal(server.url, fixture.url);
    assert.equal(server.headers.Authorization, "Bearer ${AGENT_DECK_RUN_TOKEN}");
    assert.equal(server.headers["x-agent-deck-deck-id"], "${AGENT_DECK_ID}");
    assert.equal(plan.env.AGENT_DECK_RUN_TOKEN, TOKEN_A, "the claim key reaches the child env only");
    assert.equal(plan.env.AGENT_DECK_ID, DECK_ID);
    assert.ok(!plan.argv.join(" ").includes(TOKEN_A), "no grant in argv");
    assert.ok(!JSON.stringify(plan.mcpConfig).includes(TOKEN_A), "no grant in MCP config");
    const result = JSON.parse(readFileSync(join(workspace, "result.json"), "utf8"));
    assert.equal(result.skillText, "PROD-SKILL-BODY", "runtime read its deck's playbook through the grant");
    const inits = fixture.records.filter((r) => r.rpc === "initialize");
    assert.ok(inits.length >= 2, "preflight and runtime both initialized");
    assert.ok(inits.every((r) => r.tokenLabel === "A" && r.deckHeader === DECK_ID), "preflight and runtime carry the claim key and job deck");

    // A deck the claim key does not list: Deck's own refusal fails the
    // job deck_bind_failed and the CLI never starts.
    const otherDeck = "99999999-9999-4999-8999-999999999999";
    // Seed Runner's standing key for the out-of-scope deck too, so the
    // submit passes the dispatcher's deck_key_missing check and the job
    // reaches the node, where Deck's own grant refusal fails it. The
    // seeded key is TOKEN_A: a valid grant, but for DECK_ID only, so the
    // refusal is out-of-scope.
    seedDeckKey(service.dispatcher, otherDeck, TOKEN_A);
    const job2 = { ...makeJob("job-node-grant-2", grant.id, workspace), deckId: otherDeck };
    await service.dispatcher.submit({ principal: { ownerId: "owner-deck-1" }, job: job2, grant });
    statuses = await waitForTerminalStatuses(service, [job2]);
    assert.equal(statuses[job2.id], "failed");
    const failed = await service.dispatcher.status({ principal: { ownerId: "owner-deck-1" }, jobId: job2.id });
    assert.equal(failed.failure?.code, "deck_bind_failed");
    assert.equal(failed.failure?.reason, "RESOURCE_OUT_OF_SCOPE");
    assert.equal(plans.length, 1, "no CLI started for the out-of-scope deck");

    controller.abort();
    await nodePromise;
    nodePromise = null;
    assert.equal(fixture.sessions.size, 0, "every session (preflight + runtime) cleaned up");
    assert.deepEqual(scanTreeForToken(workspace, TOKEN_A), [], "no grant retained in workspace files");
    assert.ok(!logs.join("\n").includes(TOKEN_A), "no grant in node logs");
    assert.ok(!logs.some((line) => line.includes("AGENT_RUNNER_DECK_MCP_TOKEN_FILE")), "no ignore notice when the retired variable is unset");
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("production node service ignores the retired Deck key-file variable: missing file starts, one notice, claim key binds", async () => {
  const root = tempRoot("prod-ignored");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  const tokens = new Map([[CLAIM_KEY_A, { label: "claim-A", deckId: DECK_ID, workspaceRoot: canonicalWorkspace, playbookId: "pb-ignored", body: "IGNORED-FILE-SKILL-BODY" }]]);
  const fixture = await startGrantDeckFixture(tokens);
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: () => {}, dispatcherHost: CLAIM_DISPATCHER_HOST });
  const plans = [];
  const logs = [];
  try {
    setDispatcherDeckKey(root, DECK_ID, CLAIM_KEY_A);
    const job = claimJob("job-ignored-keyfile", claimTestGrant().id, workspace);
    const status = await runJobThroughNodeService({
      root, service, job, grant: claimTestGrant(), logs,
      spawnFn: httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: "pb-ignored" }, onPlan: (plan) => plans.push(plan) }),
      deckEnv: {
        AGENT_RUNNER_DECK_MCP_URL: fixture.url,
        // Points at a file that does not exist: the node must start
        // normally, never open it, and bind with the claim key instead.
        AGENT_RUNNER_DECK_MCP_TOKEN_FILE: join(root, "missing-deck-grant"),
      },
    });
    assert.equal(status.status, "completed", JSON.stringify(status.failure ?? {}));
    assert.equal(plans.length, 1);
    assert.equal(plans[0].env.AGENT_DECK_RUN_TOKEN, CLAIM_KEY_A, "job binds its deck with the claim key");
    const result = JSON.parse(readFileSync(join(workspace, "result.json"), "utf8"));
    assert.equal(result.skillText, "IGNORED-FILE-SKILL-BODY");
    const inits = fixture.records.filter((r) => r.rpc === "initialize");
    assert.ok(inits.length >= 2 && inits.every((r) => r.tokenLabel === "claim-A"),
      "preflight and launched entry present the claim key");
    const notices = logs.filter((line) => line.includes("AGENT_RUNNER_DECK_MCP_TOKEN_FILE"));
    assert.equal(notices.length, 1, "exactly one ignore notice at node start");
    assert.match(notices[0], /ignored/, "notice says the variable is ignored");
    assert.match(notices[0], /arrive with the job/, "notice says keys now arrive with the job");
    assert.ok(!notices[0].includes(CLAIM_KEY_A), "notice carries no file content or key");
    assert.ok(!logs.join("\n").includes(CLAIM_KEY_A), "no claim key in node logs");
  } finally {
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("wrong grant, redirect and unavailable endpoints fail deck_bind_failed with no spawn and no grant in the outcome", async () => {
  const root = tempRoot("failclosed");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const tokens = new Map([[TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: realpathSync(workspace), playbookId: "pb-1", body: "SKILL" }]]);
  const fixture = await startGrantDeckFixture(tokens);
  const closedPort = fixture.port;
  const cases = [];
  try {
    // Each case's claim key is what the node presents: seeded into the
    // dispatcher's key store (submit requires one), except the
    // no-claim-key case, which seeds for submit then removes the key
    // before the claim so the claim itself carries none.
    const runCase = async ({ label, endpoint, claimKey = TOKEN_A, stripClaimKey = false, configure, expectReason }) => {
      const deckKeyStore = createDeckKeyStore();
      const dispatcher = createJobDispatcher({ path: ":memory:", now: () => 1_700_000_000_000, deckKeyStore });
      deckKeyStore.set({ deckId: DECK_ID, key: claimKey });
      let spawns = 0;
      const { pull, worker } = await setupGrantWorker({
        root, dispatcher, endpoint,
        spawnFn: async () => { spawns += 1; return { exitCode: 0, lines: [] }; },
      });
      configure?.();
      await dispatcher.submit({
        principal: { ownerId: "owner-deck-1" },
        job: makeJob(`job-${label}`, "grant-deck-readonly-1", workspace),
        grant: makeGrant("grant-deck-readonly-1"),
      });
      if (stripClaimKey) deckKeyStore.remove({ deckId: DECK_ID });
      const claim = await pull.claimNext();
      assert.ok(claim, `expected a claim for job-${label}`);
      const recordsBefore = fixture.records.length;
      const outcome = await worker.runClaimed(claim);
      assert.equal(outcome.status, "failed", label);
      assert.equal(spawns, 0, `${label}: adapter never spawned`);
      assert.equal(outcome.deckPreflight?.code, "deck_bind_failed", label);
      assert.match(outcome.reason ?? "", expectReason, label);
      if (stripClaimKey) {
        const inits = fixture.records.slice(recordsBefore).filter((r) => r.rpc === "initialize");
        assert.ok(inits.length >= 1 && inits.every((r) => r.tokenLabel === "none"),
          `${label}: bind check carries no Authorization header`);
      }
      for (const token of [TOKEN_A, TOKEN_WRONG]) {
        assert.ok(!JSON.stringify(outcome).includes(token), `${label}: outcome carries no grant`);
      }
      cases.push(label);
      dispatcher.close();
      deckKeyStore.close();
    };
    await runCase({ label: "wrong-grant", endpoint: { url: fixture.url }, claimKey: TOKEN_WRONG, expectReason: /GRANT_REQUIRED/ });
    // No claim key: entry and bind check are bearer-free (a stale
    // endpoint `token` field is ignored) and Deck's own refusal —
    // GRANT_REQUIRED on the bearer-free bind check — fails the job.
    await runCase({ label: "no-claim-key", endpoint: { url: fixture.url, token: TOKEN_A }, stripClaimKey: true, expectReason: /GRANT_REQUIRED/ });
    await runCase({
      label: "redirect",
      endpoint: { url: fixture.url },
      configure: () => { fixture.mode = "redirect"; },
      expectReason: /redirect/i,
    });
    fixture.mode = "ok";
    await fixture.close();
    await runCase({ label: "unavailable", endpoint: { url: `http://127.0.0.1:${closedPort}/mcp` }, expectReason: /unavailable/ });
    assert.deepEqual(cases.sort(), ["no-claim-key", "redirect", "unavailable", "wrong-grant"]);
    assert.ok(fixture.records.every((r) => r.query === ""), "grants never in URLs");
  } finally {
    fixture.mode = "ok";
    await fixture.close().catch(() => {});
    rmSync(root, { recursive: true, force: true });
  }
});

async function startLocalDeckFixture() {
  const records = [];
  const fixture = { mode: "reject", records, port: null, url: null, close: null };
  const server = createServer(async (req, res) => {
    const url = new URL(req.url, "http://fixture.invalid");
    let raw = "";
    for await (const chunk of req) raw += chunk;
    let body = null;
    try { body = raw ? JSON.parse(raw) : null; } catch { body = null; }
    const record = {
      method: req.method,
      path: url.pathname,
      rpc: body?.method ?? null,
      deckHeader: req.headers["x-agent-deck-deck-id"] ?? null,
      workspaceHeader: req.headers["x-agent-deck-workspace"] ?? null,
      sessionId: req.headers["mcp-session-id"] ?? null,
      authorization: req.headers.authorization ?? null,
    };
    records.push(record);
    if (url.pathname !== "/mcp") return envelope(res, 404, "NOT_FOUND");
    if (req.method === "DELETE") {
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end("{}");
    }
    if (record.rpc === "initialize") {
      if (fixture.mode === "reject") return envelope(res, 404, "LAUNCH_DECK_INVALID: Deck not found");
      res.writeHead(200, { "Content-Type": "application/json", "mcp-session-id": "sess-local-1" });
      return res.end(JSON.stringify({
        jsonrpc: "2.0", id: body.id,
        result: { protocolVersion: "2024-11-05", capabilities: { tools: {} }, serverInfo: { name: "agent-deck-local-fixture", version: "1.0.0" } },
      }));
    }
    if (record.rpc === "notifications/initialized") { res.writeHead(202); return res.end(); }
    return envelope(res, 400, "BAD_REQUEST");
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  fixture.port = server.address().port;
  fixture.url = `http://127.0.0.1:${fixture.port}/mcp`;
  fixture.close = () => new Promise((resolve) => server.close(resolve));
  return fixture;
}

test("local mode preflights the Deck bind before launch and fails closed with Deck's message", async () => {
  const root = tempRoot("local-preflight");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  const fakeDeck = await startLocalDeckFixture();
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: join(root, "state"),
    log: () => {},
  });
  seedDeckKey(service.dispatcher, DECK_ID);
  const controller = new AbortController();
  let nodePromise = null;
  const plans = [];
  try {
    const now = Date.now();
    const job = { ...makeJob("job-local-preflight-1", GOLDEN_VECTORS.deckReadonlyGrant.id, workspace) };
    const grant = { ...structuredClone(GOLDEN_VECTORS.deckReadonlyGrant), issuedAt: now, expiresAt: now + 3_600_000 };
    await service.dispatcher.submit({ principal: { ownerId: "owner-deck-1" }, job, grant });
    // Local mode is bearer-free: remove the stored key the submit
    // required before the node claims, so the claim carries no key and
    // this leg stays bearer-free (the claim key is the node's only key;
    // claim-key binding is covered by the claim-key cases below).
    removeDispatcherDeckKey(root, DECK_ID);
    nodePromise = runNodeService({
      name: "node-vps-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "state"),
      workspaces: [root],
      pollMs: 25,
      env: {
        HOME: root,
        PATH: "/usr/bin:/bin",
        AGENT_RUNNER_DECK_MCP_URL: fakeDeck.url,
      },
      budget: createLinuxBudget(),
      headroomSampler: healthyHeadroomSampler,
      spawnFn: async (plan) => {
        plans.push(plan);
        return { exitCode: 0, lines: [`{"type":"system","subtype":"init","session_id":"session-local-1"}\n{"type":"result","subtype":"success","result":"Done.","session_id":"session-local-1"}\n`] };
      },
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: () => {},
    });
    nodePromise.catch(() => {});

    // Rejecting Deck: the job fails deck_bind_failed with Deck's message
    // and the CLI is never invoked.
    let statuses = await waitForTerminalStatuses(service, [job]);
    assert.equal(statuses[job.id], "failed");
    const failedStatus = await service.dispatcher.status({ principal: { ownerId: "owner-deck-1" }, jobId: job.id });
    assert.equal(failedStatus.failure?.code, "deck_bind_failed");
    assert.equal(failedStatus.failure?.reason, "LAUNCH_DECK_INVALID: Deck not found");
    assert.equal(failedStatus.snapshot.failure?.code, "deck_bind_failed");
    assert.equal(plans.length, 0, "fake CLI records no invocation when the Deck bind fails");
    const rejectedInit = fakeDeck.records.find((r) => r.rpc === "initialize");
    assert.equal(rejectedInit.deckHeader, DECK_ID);
    assert.equal(rejectedInit.workspaceHeader, canonicalWorkspace);
    assert.equal(rejectedInit.authorization, null, "local mode carries no bearer");

    // Accepting Deck: preflight passes, the CLI starts with the same
    // Deck headers as before, and the preflight session is closed.
    fakeDeck.mode = "ok";
    const job2 = { ...makeJob("job-local-preflight-2", GOLDEN_VECTORS.deckReadonlyGrant.id, workspace) };
    seedDeckKey(service.dispatcher, DECK_ID); // submit requires a stored key again
    await service.dispatcher.submit({ principal: { ownerId: "owner-deck-1" }, job: job2, grant });
    // As above: keep this leg bearer-free. The removal runs synchronously
    // in the same turn as the submit resolves, before the node's next
    // poll can claim the job.
    removeDispatcherDeckKey(root, DECK_ID);
    statuses = await waitForTerminalStatuses(service, [job2]);
    controller.abort();
    await nodePromise;
    nodePromise = null;
    assert.equal(statuses[job2.id], "completed");
    assert.equal(plans.length, 1, "CLI starts after a passing preflight");
    const server = plans[0].mcpConfig.mcpServers["agent-deck"];
    assert.equal(server.url, fakeDeck.url);
    assert.deepEqual(server.headers, {
      "x-agent-deck-deck-id": "${AGENT_DECK_ID}",
      "x-agent-deck-workspace": "${AGENT_DECK_WORKSPACE_ROOT}",
    });
    assert.equal(plans[0].env.AGENT_DECK_ID, DECK_ID);
    const acceptedInit = fakeDeck.records.filter((r) => r.rpc === "initialize").at(-1);
    assert.equal(acceptedInit.deckHeader, DECK_ID);
    assert.equal(acceptedInit.workspaceHeader, canonicalWorkspace);
    assert.ok(
      fakeDeck.records.some((r) => r.method === "DELETE" && r.sessionId === "sess-local-1"),
      "preflight session is closed (DELETE) after a passing initialize",
    );
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    await fakeDeck.close();
    rmSync(root, { recursive: true, force: true });
  }
});

// -- Claim-carried Deck keys (dispatcher sends the job's deck key with the
// claim; the node binds with it per job). Keys are stored on the dispatcher
// through the same store `deck-key set` writes, in the dispatcher database.

function setDispatcherDeckKey(root, deckId, key) {
  const store = createDeckKeyStore({ path: join(root, "state", "dispatcher.db") });
  try { store.set({ deckId, key }); } finally { store.close(); }
}

function removeDispatcherDeckKey(root, deckId) {
  const store = createDeckKeyStore({ path: join(root, "state", "dispatcher.db") });
  try { store.remove({ deckId }); } finally { store.close(); }
}

function claimTestGrant() {
  const now = Date.now();
  return { ...structuredClone(GOLDEN_VECTORS.deckReadonlyGrant), issuedAt: now, expiresAt: now + 3_600_000 };
}

const CLAIM_DISPATCHER_HOST = process.platform === "darwin" ? "mac" : "vps";

// A claim-test job placed on this platform's node host (the production
// node labels itself mac on Darwin, vps elsewhere) with remote opt-in
// for the off-dispatcher-host case.
function claimJob(id, grantId, workspacePath, deckId = DECK_ID) {
  return {
    ...makeJob(id, grantId, workspacePath),
    deckId,
    placement: { host: CLAIM_DISPATCHER_HOST, remote: true },
  };
}

/**
 * Submit one job and run it through a fresh production node service
 * (node stopped again before returning), returning its status record.
 */
async function runJobThroughNodeService({ root, service, job, grant, deckEnv, spawnFn, logs = [], name = "node-mac-1", afterSubmit = null }) {
  await service.dispatcher.submit({ principal: { ownerId: "owner-deck-1" }, job, grant });
  // Runs after submit, before the node starts (so it can change what the
  // claim will carry, e.g. removing the stored key the submit required).
  if (afterSubmit) await afterSubmit();
  const controller = new AbortController();
  const nodePromise = runNodeService({
    name,
    endpoint: `127.0.0.1:${service.address.port}`,
    stateDir: join(root, "state"),
    workspaces: [root],
    pollMs: 25,
    env: { HOME: root, PATH: "/usr/bin:/bin", ...deckEnv },
    budget: createLinuxBudget(),
    headroomSampler: healthyHeadroomSampler,
    spawnFn,
    capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
    signal: controller.signal,
    log: (line) => logs.push(String(line)),
  });
  nodePromise.catch(() => {});
  try {
    await waitForTerminalStatuses(service, [job]);
  } finally {
    controller.abort();
    await nodePromise.catch(() => {});
  }
  return service.dispatcher.status({ principal: { ownerId: "owner-deck-1" }, jobId: job.id });
}

async function assertKeyAbsentEverywhere({ service, root, jobId, key, extra = [] }) {
  const principal = { ownerId: "owner-deck-1" };
  const status = await service.dispatcher.status({ principal, jobId });
  const listed = await service.dispatcher.list({ principal });
  const events = await service.dispatcher.readEvents({ principal, jobId, afterSeq: 0 });
  const adminToken = readFileSync(join(root, "state", "admin-token"), "utf8").trim();
  const adminRes = await fetch(`http://127.0.0.1:${service.address.port}/v1/admin/job-status`, {
    method: "POST",
    headers: { "content-type": "application/json", authorization: `Bearer ${adminToken}` },
    body: JSON.stringify({ ownerId: "owner-deck-1", jobId }),
  });
  const adminText = await adminRes.text();
  for (const [label, text] of [
    ["status", JSON.stringify(status)],
    ["list", JSON.stringify(listed)],
    ["events", JSON.stringify(events)],
    ["admin job-status", adminText],
    ...extra,
  ]) {
    assert.ok(!text.includes(key), `${label} carries no claim key`);
  }
  return status;
}

test("claim key: decks A and B each bind with their own dispatcher key and no node key file", async () => {
  const root = tempRoot("claim-ab");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  const tokens = new Map([
    [CLAIM_KEY_A, { label: "claim-A", deckId: DECK_ID, workspaceRoot: canonicalWorkspace, playbookId: "pb-a", body: "SKILL-A-BODY" }],
    [CLAIM_KEY_B, { label: "claim-B", deckId: DECK_B_CLAIM, workspaceRoot: canonicalWorkspace, playbookId: "pb-b", body: "SKILL-B-BODY" }],
  ]);
  const fixture = await startGrantDeckFixture(tokens);
  const dispatcherLogs = [];
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: (line) => dispatcherLogs.push(String(line)), dispatcherHost: CLAIM_DISPATCHER_HOST });
  const plans = [];
  const logs = [];
  const grant = claimTestGrant();
  try {
    setDispatcherDeckKey(root, DECK_ID, CLAIM_KEY_A);
    setDispatcherDeckKey(root, DECK_B_CLAIM, CLAIM_KEY_B);
    const spawnFn = httpRuntimeDouble({
      playbookByDeck: { [DECK_ID]: "pb-a", [DECK_B_CLAIM]: "pb-b" },
      onPlan: (plan) => plans.push(plan),
    });
    // Deck A job: no key file on the node, the claim carries A's key.
    const jobA = claimJob("job-claim-a", grant.id, workspace);
    const statusA = await runJobThroughNodeService({
      root, service, job: jobA, grant, logs, spawnFn,
      deckEnv: { AGENT_RUNNER_DECK_MCP_URL: fixture.url },
    });
    assert.equal(statusA.status, "completed", JSON.stringify(statusA.failure ?? {}));
    assert.equal(plans.length, 1);
    assert.equal(plans[0].env.AGENT_DECK_RUN_TOKEN, CLAIM_KEY_A, "A's claim key reaches the child env only");
    assert.equal(plans[0].env.AGENT_DECK_ID, DECK_ID);
    assert.ok(!plans[0].argv.join(" ").includes(CLAIM_KEY_A), "no claim key in argv");
    assert.ok(!JSON.stringify(plans[0].mcpConfig).includes(CLAIM_KEY_A), "no claim key in MCP config");
    assert.equal(plans[0].mcpConfig.mcpServers["agent-deck"].headers.Authorization, "Bearer ${AGENT_DECK_RUN_TOKEN}");
    let result = JSON.parse(readFileSync(join(workspace, "result.json"), "utf8"));
    assert.equal(result.skillText, "SKILL-A-BODY", "playbook read through A's key");
    assert.equal(result.mcpCarriesToken, false);
    let inits = fixture.records.filter((r) => r.rpc === "initialize");
    assert.ok(inits.length >= 2 && inits.every((r) => r.tokenLabel === "claim-A" && r.deckHeader === DECK_ID),
      "preflight and launched entry both present A's key for deck A");

    // Deck B job: its own key, same node configuration (still no key file).
    const jobB = claimJob("job-claim-b", grant.id, workspace, DECK_B_CLAIM);
    const statusB = await runJobThroughNodeService({
      root, service, job: jobB, grant, logs, spawnFn,
      deckEnv: { AGENT_RUNNER_DECK_MCP_URL: fixture.url },
    });
    assert.equal(statusB.status, "completed", JSON.stringify(statusB.failure ?? {}));
    assert.equal(plans.length, 2);
    assert.equal(plans[1].env.AGENT_DECK_RUN_TOKEN, CLAIM_KEY_B, "B's claim key reaches the child env only");
    assert.ok(!plans[1].argv.join(" ").includes(CLAIM_KEY_B), "no claim key in argv");
    assert.ok(!JSON.stringify(plans[1].mcpConfig).includes(CLAIM_KEY_B), "no claim key in MCP config");
    result = JSON.parse(readFileSync(join(workspace, "result.json"), "utf8"));
    assert.equal(result.skillText, "SKILL-B-BODY", "playbook read through B's key");
    inits = fixture.records.filter((r) => r.rpc === "initialize");
    const initsB = inits.filter((r) => r.deckHeader === DECK_B_CLAIM);
    assert.ok(initsB.length >= 2 && initsB.every((r) => r.tokenLabel === "claim-B"),
      "preflight and launched entry both present B's key for deck B");

    await assertKeyAbsentEverywhere({
      service, root, jobId: jobA.id, key: CLAIM_KEY_A,
      extra: [["node logs", logs.join("\n")], ["dispatcher logs", dispatcherLogs.join("\n")]],
    });
    await assertKeyAbsentEverywhere({
      service, root, jobId: jobB.id, key: CLAIM_KEY_B,
      extra: [["node logs", logs.join("\n")], ["dispatcher logs", dispatcherLogs.join("\n")]],
    });
    assert.ok(!logs.join("\n").includes(CLAIM_KEY_A) && !logs.join("\n").includes(CLAIM_KEY_B), "no claim key in node logs");
    assert.ok(!dispatcherLogs.join("\n").includes(CLAIM_KEY_A) && !dispatcherLogs.join("\n").includes(CLAIM_KEY_B), "no claim key in dispatcher logs");
    assert.deepEqual(scanTreeForToken(workspace, CLAIM_KEY_A), [], "no claim key in workspace files");
    assert.deepEqual(scanTreeForToken(workspace, CLAIM_KEY_B), [], "no claim key in workspace files");
    assert.equal(fixture.sessions.size, 0, "every session cleaned up");
  } finally {
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("claim key fallback: no claim key is bearer-free (there is no node key file)", async () => {
  const root = tempRoot("claim-fallback");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const localDeck = await startLocalDeckFixture();
  const dispatcherLogs = [];
  const logs = [];
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: (line) => dispatcherLogs.push(String(line)), dispatcherHost: CLAIM_DISPATCHER_HOST });
  const grant = claimTestGrant();
  try {
    // No stored key at claim time: bearer-free entry and bind check,
    // exactly the loopback behaviour — Deck's own answer decides. (A
    // stored key exists only because submit requires one — NOT-1433 —
    // and is removed before the node claims, leaving a claim that
    // carries no key, as an older dispatcher or a keyless deck would.)
    setDispatcherDeckKey(root, DECK_ID, CLAIM_KEY_WINS);
    localDeck.mode = "ok";
    const jobBare = claimJob("job-bearer-free", grant.id, workspace);
    const barePlans = [];
    const status = await runJobThroughNodeService({
      root, service, job: jobBare, grant, logs,
      afterSubmit: () => removeDispatcherDeckKey(root, DECK_ID),
      spawnFn: async (plan) => {
        barePlans.push(plan);
        return { exitCode: 0, lines: [`{"type":"system","subtype":"init","session_id":"session-bare-1"}\n{"type":"result","subtype":"success","result":"Done.","session_id":"session-bare-1"}\n`] };
      },
      deckEnv: { AGENT_RUNNER_DECK_MCP_URL: localDeck.url },
    });
    assert.equal(status.status, "completed", JSON.stringify(status.failure ?? {}));
    assert.equal(barePlans.length, 1);
    assert.equal(barePlans[0].env.AGENT_DECK_RUN_TOKEN, undefined, "no bearer without a claim key");
    assert.ok(!("Authorization" in (barePlans[0].mcpConfig.mcpServers["agent-deck"].headers ?? {})),
      "bearer-free entry carries no Authorization header");
    const bareInit = localDeck.records.find((r) => r.rpc === "initialize");
    assert.equal(bareInit.authorization, null, "bearer-free preflight carries no bearer");
    assert.ok(!dispatcherLogs.join("\n").includes(CLAIM_KEY_WINS)
      && !logs.join("\n").includes(CLAIM_KEY_WINS), "no claim key in dispatcher or node logs");
  } finally {
    await service.close();
    await localDeck.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("claim key rotation: deck-key set replacing a key applies to the next job with no node restart", async () => {
  const root = tempRoot("claim-rotate");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  const tokens = new Map([
    [CLAIM_KEY_ROT_OLD, { label: "rot-old", deckId: DECK_ID, workspaceRoot: canonicalWorkspace, playbookId: "pb-rot", body: "ROT-SKILL-BODY" }],
    [CLAIM_KEY_ROT_NEW, { label: "rot-new", deckId: DECK_ID, workspaceRoot: canonicalWorkspace, playbookId: "pb-rot", body: "ROT-SKILL-BODY" }],
  ]);
  const fixture = await startGrantDeckFixture(tokens);
  const dispatcherLogs = [];
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: (line) => dispatcherLogs.push(String(line)), dispatcherHost: CLAIM_DISPATCHER_HOST });
  const grant = claimTestGrant();
  const plans = [];
  const logs = [];
  const controller = new AbortController();
  let nodePromise = null;
  try {
    setDispatcherDeckKey(root, DECK_ID, CLAIM_KEY_ROT_OLD);
    nodePromise = runNodeService({
      name: "node-mac-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "state"),
      workspaces: [root],
      pollMs: 25,
      env: { HOME: root, PATH: "/usr/bin:/bin", AGENT_RUNNER_DECK_MCP_URL: fixture.url },
      budget: createLinuxBudget(),
      headroomSampler: healthyHeadroomSampler,
      spawnFn: httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: "pb-rot" }, onPlan: (plan) => plans.push(plan) }),
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: (line) => logs.push(String(line)),
    });
    nodePromise.catch(() => {});
    const jobOld = claimJob("job-rot-old", grant.id, workspace);
    await service.dispatcher.submit({ principal: { ownerId: "owner-deck-1" }, job: jobOld, grant });
    let statuses = await waitForTerminalStatuses(service, [jobOld]);
    assert.equal(statuses[jobOld.id], "completed");
    assert.equal(plans.at(-1).env.AGENT_DECK_RUN_TOKEN, CLAIM_KEY_ROT_OLD);

    // Replace the stored key (what `deck-key set` writes) while the node
    // keeps running: the next claimed job presents the new key.
    setDispatcherDeckKey(root, DECK_ID, CLAIM_KEY_ROT_NEW);
    const jobNew = claimJob("job-rot-new", grant.id, workspace);
    await service.dispatcher.submit({ principal: { ownerId: "owner-deck-1" }, job: jobNew, grant });
    statuses = await waitForTerminalStatuses(service, [jobNew]);
    assert.equal(statuses[jobNew.id], "completed", "rotated key binds with no node restart");
    assert.equal(plans.at(-1).env.AGENT_DECK_RUN_TOKEN, CLAIM_KEY_ROT_NEW, "next job presents the replacement key");
    assert.ok(!plans.at(-1).argv.join(" ").includes(CLAIM_KEY_ROT_NEW), "no claim key in argv");
    assert.ok(!JSON.stringify(plans.at(-1).mcpConfig).includes(CLAIM_KEY_ROT_NEW), "no claim key in MCP config");
    const inits = fixture.records.filter((r) => r.rpc === "initialize");
    assert.ok(inits.some((r) => r.tokenLabel === "rot-old"), "first job presented the old key");
    assert.ok(inits.slice(-2).every((r) => r.tokenLabel === "rot-new"), "second job's preflight and entry present the new key");
    const result = JSON.parse(readFileSync(join(workspace, "result.json"), "utf8"));
    assert.equal(result.skillText, "ROT-SKILL-BODY");
    await assertKeyAbsentEverywhere({
      service, root, jobId: jobNew.id, key: CLAIM_KEY_ROT_NEW,
      extra: [["node logs", logs.join("\n")], ["dispatcher logs", dispatcherLogs.join("\n")]],
    });
    assert.ok(!dispatcherLogs.join("\n").includes(CLAIM_KEY_ROT_OLD)
      && !dispatcherLogs.join("\n").includes(CLAIM_KEY_ROT_NEW), "no rotated claim key in dispatcher logs");
    assert.deepEqual(scanTreeForToken(workspace, CLAIM_KEY_ROT_NEW), [], "no claim key in workspace files");
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("claim key over plain http to a public host fails deck_bind_failed before the CLI and sends nothing", async () => {
  const root = tempRoot("claim-cleartext");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  const tokens = new Map([
    [CLAIM_KEY_A, { label: "claim-A", deckId: DECK_ID, workspaceRoot: canonicalWorkspace, playbookId: "pb-a", body: "SKILL-A-BODY" }],
  ]);
  const fixture = await startGrantDeckFixture(tokens);
  const dispatcherLogs = [];
  const service = await startDispatcherService({ bind: "127.0.0.1:0", stateDir: join(root, "state"), log: (line) => dispatcherLogs.push(String(line)), dispatcherHost: CLAIM_DISPATCHER_HOST });
  const grant = claimTestGrant();
  const plans = [];
  const logs = [];
  try {
    setDispatcherDeckKey(root, DECK_ID, CLAIM_KEY_A);
    // Same claim key over loopback completes first (delivery itself works)…
    const jobOk = claimJob("job-cleartext-ok", grant.id, workspace);
    let status = await runJobThroughNodeService({
      root, service, job: jobOk, grant, logs,
      spawnFn: httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: "pb-a" }, onPlan: (plan) => plans.push(plan) }),
      deckEnv: { AGENT_RUNNER_DECK_MCP_URL: fixture.url },
    });
    assert.equal(status.status, "completed", JSON.stringify(status.failure ?? {}));
    assert.equal(plans.length, 1);

    // …then the same key with a plain-http public Deck endpoint fails
    // closed before any CLI starts. A recording fetch (injected by
    // replacing globalThis.fetch for this leg only, delegating to the
    // real one) proves no request leaves for the public host and no
    // request anywhere carries the key — the loopback fixture alone
    // could never observe a request to deck.example.test.
    const recordsBefore = fixture.records.length;
    const jobBad = claimJob("job-cleartext-bad", grant.id, workspace);
    const sentRequests = [];
    const realFetch = globalThis.fetch;
    globalThis.fetch = async (url, init = {}) => {
      const headerLines = [];
      const hdrs = init?.headers;
      if (hdrs?.forEach) hdrs.forEach((value, name) => headerLines.push(`${String(name)}: ${String(value)}`));
      else if (hdrs && typeof hdrs === "object") {
        for (const [name, value] of Object.entries(hdrs)) headerLines.push(`${name}: ${String(value)}`);
      }
      sentRequests.push({
        url: String(url),
        headers: headerLines.join("\n"),
        body: typeof init?.body === "string" ? init.body : null,
      });
      return realFetch(url, init);
    };
    try {
      status = await runJobThroughNodeService({
        root, service, job: jobBad, grant, logs,
        spawnFn: httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: "pb-a" }, onPlan: (plan) => plans.push(plan) }),
        deckEnv: { AGENT_RUNNER_DECK_MCP_URL: "http://deck.example.test:1110/mcp" },
      });
    } finally {
      globalThis.fetch = realFetch;
    }
    assert.equal(status.status, "failed");
    assert.equal(status.failure?.code, "deck_bind_failed");
    assert.match(status.failure?.reason ?? "", /neither loopback nor a tailnet/);
    assert.equal(plans.length, 1, "no CLI started for the clear-text claim key");
    const newRecords = fixture.records.slice(recordsBefore);
    assert.deepEqual(newRecords, [], "fake Deck receives no request carrying the key");
    assert.deepEqual(sentRequests.filter((r) => r.url.includes("deck.example.test")), [],
      "no request leaves for the plain-http public Deck endpoint");
    assert.ok(!JSON.stringify(sentRequests).includes(CLAIM_KEY_A),
      "no outgoing request (url, headers or body) carries the claim key");
    // The production preflight factory itself refuses before any fetch:
    // with a counting fetch stub it must throw without calling it.
    let preflightFetches = 0;
    globalThis.fetch = async () => { preflightFetches += 1; throw new Error("fetch must not be called"); };
    try {
      const opts = nodeDeckOptions("claude", { url: "http://deck.example.test:1110/mcp" });
      assert.throws(
        () => opts.deckPreflightFor({ claim: { deckKey: CLAIM_KEY_A }, deckId: DECK_ID, workspaceRoot: canonicalWorkspace }),
        /neither loopback nor a tailnet/,
      );
    } finally {
      globalThis.fetch = realFetch;
    }
    assert.equal(preflightFetches, 0, "preflight factory sends nothing over clear text");
    await assertKeyAbsentEverywhere({
      service, root, jobId: jobBad.id, key: CLAIM_KEY_A,
      extra: [["node logs", logs.join("\n")], ["dispatcher logs", dispatcherLogs.join("\n")]],
    });
    assert.ok(!dispatcherLogs.join("\n").includes(CLAIM_KEY_A), "no claim key in dispatcher logs");
    assert.deepEqual(scanTreeForToken(workspace, CLAIM_KEY_A), [], "no claim key in workspace files");
  } finally {
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});
