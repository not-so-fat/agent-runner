// Deck worker MCP HTTP consumer fixture matrix (agent-deck PR #332
// contract): a fake streamable-HTTP MCP server on loopback implementing
// the published surface (POST/DELETE /mcp, Authorization bearer scoped
// per run, mcp-session-id follow-ups, x-agent-deck-* scope headers,
// GRANT_REQUIRED / RESOURCE_OUT_OF_SCOPE envelopes), driven through the
// production node wiring (src/service.js) and LocalWorker. No real
// accounts, no live services, no local agent-deck binary anywhere.

import { test } from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { GOLDEN_VECTORS, PROTOCOL_VERSION } from "../src/protocol.js";
import { createJobDispatcher } from "../src/jobs.js";
import { createPullNode } from "../src/leases.js";
import { createLocalWorker } from "../src/node.js";
import { createLaunchAdapter, discoverLocalCapabilities } from "../src/adapters.js";
import { createLinuxBudget } from "../src/linux-budget.js";
import { resolveWorkerSkillBinding, normalizeWorkerMcpUrl, createWorkerSkillClient } from "../src/worker-skills.js";
import { nodeSkillServers, runNodeService, startDispatcherService } from "../src/service.js";

const DECK_ID = GOLDEN_VECTORS.deckReadonlyJob.deckId;
const TOKEN_A = "per-run-token-A-do-not-log";
const TOKEN_B = "per-run-token-B-do-not-log";
const TOKEN_EXPIRED = "expired-token-do-not-log";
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

test("local Deck MCP binds deck names and UUIDs for every runtime and yields to worker grants", () => {
  const url = "http://127.0.0.1:1110/mcp";
  const headers = {
    "x-agent-deck-deck-id": "${AGENT_DECK_ID}",
    "x-agent-deck-workspace": "${AGENT_DECK_WORKSPACE_ROOT}",
  };
  const env = { AGENT_RUNNER_DECK_MCP_URL: url };
  for (const runtime of ["claude", "codex", "cursor", "muse"]) {
    const [local] = nodeSkillServers(runtime, env);
    for (const deckId of ["planner", "12345678-1234-1234-1234-123456789abc"]) {
      assert.deepEqual(local({ deckId, workspaceRoot: "/workspaces/fixture" }),
        { name: "agent-deck", url, headers }, `${runtime} ${deckId}`);
    }
    // The legacy Claude-only variable still names the same single endpoint.
    const [legacy] = nodeSkillServers(runtime, { AGENT_RUNNER_CLAUDE_MCP_URL: url });
    assert.deepEqual(legacy({ deckId: "planner", workspaceRoot: "/workspaces/fixture" }),
      { name: "agent-deck", url, headers }, `${runtime} legacy alias`);
  }
  // No local endpoint configured: no Deck server at all — the stale stdio
  // `agent-deck` command fallback (which inherited the node default deck)
  // is gone, even when AGENT_DECK_URL/AGENT_DECK_MCP_COMMAND are set.
  for (const runtime of ["claude", "codex", "cursor", "muse"]) {
    assert.deepEqual(nodeSkillServers(runtime, {
      AGENT_DECK_URL: "https://deck.example.test",
      AGENT_DECK_MCP_COMMAND: "deck-mcp",
    }), [], runtime);
  }
  const serverFor = () => {};
  assert.deepEqual(nodeSkillServers("claude", env, { serverFor }), [serverFor]);
  assert.deepEqual(nodeSkillServers("codex", env, { serverFor }), [serverFor]);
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
 * Fake Deck worker MCP listener implementing the merged contract.
 * tokens: Map<token, {label, deckId, workspaceRoot, playbookId, body, expired?}>
 */
async function startWorkerMcpFixture(tokens) {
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
      return res.end(JSON.stringify({ status: "ok", listener: "worker", liveSessions: sessions.size }));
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
 */
function httpRuntimeDouble({ playbookByDeck, onPlan = null, blockOnSignal = false, barrier = null, seen = null } = {}) {
  return async (plan, helpers) => {
    onPlan?.(plan, helpers);
    const server = plan.mcpConfig?.mcpServers?.["agent-deck"];
    const token = plan.env.AGENT_DECK_RUN_TOKEN ?? null;
    const auth = server.headers.Authorization.replace("${AGENT_DECK_RUN_TOKEN}", token ?? "");
    const deckId = plan.env.AGENT_DECK_ID ?? null;
    if (seen) seen.push({ deckId, token, argvHasToken: token ? plan.argv.join(" ").includes(token) : false });
    const headers = { "Content-Type": "application/json", Accept: "application/json, text/event-stream", Authorization: auth };
    for (const [key, value] of Object.entries(server.headers)) {
      if (key.toLowerCase() !== "authorization") headers[key] = value;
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
  const job = structuredClone(GOLDEN_VECTORS.deckReadonlyJob);
  job.id = id;
  job.idempotencyKey = `idem-${id}`;
  job.grantId = grantId;
  job.workspace = { ...job.workspace, path: workspacePath };
  job.createdAt = GOLDEN_VECTORS.deckReadonlyJob.createdAt;
  return job;
}

function makeGrant(id) {
  return { ...structuredClone(GOLDEN_VECTORS.deckReadonlyGrant), id };
}

async function setupHttpWorker({ root, dispatcher, spawnFn, binding, grantReferences }) {
  const token = await dispatcher.createEnrolmentToken({ nodeId: "node-vps-1" });
  const pull = createPullNode({
    dispatcher,
    nodeId: "node-vps-1",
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
    deck: { url: binding.origin },
    deckRunToken: (job, ctx) => ctx?.grantRef ?? binding.tokenFor(job),
    skillServers: [binding.serverFor],
    skillPreflightFor: (ctx) => binding.clientFor(ctx),
    grantReferences,
    cancelPollMs: 60_000,
  });
  return { pull, worker };
}

async function submitAndClaim({ dispatcher, pull, job, grant }) {
  await dispatcher.submit({
    principal: { ownerId: job.owner.id },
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
      const record = await service.dispatcher.status({ principal: { ownerId: job.owner.id }, jobId: job.id }).catch(() => null);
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

test("worker MCP endpoint validation rejects invalid targets, sanitized, and normalizes to /mcp:2211", () => {
  assert.equal(normalizeWorkerMcpUrl("http://100.64.1.2:2211").href, "http://100.64.1.2:2211/mcp");
  assert.equal(normalizeWorkerMcpUrl("100.64.1.2").href, "http://100.64.1.2:2211/mcp");
  assert.equal(normalizeWorkerMcpUrl("http://100.64.1.2:2211/mcp").href, "http://100.64.1.2:2211/mcp");
  assert.equal(normalizeWorkerMcpUrl("http://node.example.ts.net:2211/mcp").href, "http://node.example.ts.net:2211/mcp");
  assert.equal(normalizeWorkerMcpUrl("http://[fd7a:115c:a1e0::5]:2211/mcp").host, "fd7a:115c:a1e0::5");
  assert.equal(normalizeWorkerMcpUrl("127.0.0.1:9/mcp").href, "http://127.0.0.1:9/mcp");

  const invalid = [
    "https://deck.example.test/mcp", // public DNS: not a configured tailnet target
    "http://192.168.1.10:2211/mcp", // LAN
    "http://0.0.0.0:2211/mcp", // wildcard
    "ftp://100.64.1.2:2211/mcp", // scheme
    "http://100.64.1.2:2211/api", // wrong path (published contract is /mcp)
    "http://user:pass@100.64.1.2:2211/mcp", // userinfo
    `http://100.64.1.2:2211/mcp?token=${TOKEN_A}`, // token in URL
    "http://100.64.1.2:2211/mcp#frag",
    "",
  ];
  for (const value of invalid) {
    assert.throws(
      () => normalizeWorkerMcpUrl(value),
      (error) => {
        assert.equal(error.code, "worker_skill_invalid_target", value);
        assert.ok(!error.message.includes(TOKEN_A), "error never echoes the token");
        return true;
      },
      value,
    );
  }
  // Opt-in only: unset env keeps the default local configuration (null).
  assert.equal(resolveWorkerSkillBinding({}), null);
  assert.throws(() => resolveWorkerSkillBinding({ AGENT_DECK_WORKER_MCP_URL: "https://deck.example.test/mcp" }), /not a tailnet/);
});

test("worker skill client speaks the merged contract and closes its session", async () => {
  const root = tempRoot("client");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const canonical = realpathSync(workspace);
  const tokens = new Map([[TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: canonical, playbookId: "pb-1", body: "SKILL-A-BODY" }]]);
  const fixture = await startWorkerMcpFixture(tokens);
  try {
    const client = createWorkerSkillClient({
      url: fixture.url,
      token: TOKEN_A,
      deckId: DECK_ID,
      workspaceRoot: canonical,
    });
    const verified = await client.verify();
    assert.deepEqual(verified.tools, ["get_playbook"]);
    const sessionId = client.sessionId;
    assert.ok(sessionId);
    const result = await client.callTool("get_playbook", { playbook_id: "pb-1" });
    assert.match(result.content[0].text, /SKILL-A-BODY/);
    await client.close();
    await client.close();
    assert.equal(client.closed, true);
    assert.equal(client.sessionId, null);
    assert.equal(fixture.sessions.size, 0, "session deleted server-side on close");
    assert.deepEqual(fixture.deletedSessions, [sessionId]);
    const init = fixture.records.find((r) => r.rpc === "initialize");
    assert.equal(init.method, "POST");
    assert.equal(init.path, "/mcp");
    assert.equal(init.query, "", "token never in the URL");
    assert.equal(init.tokenLabel, "A");
    assert.equal(init.deckHeader, DECK_ID);
    assert.equal(init.workspaceHeader, canonical);
    const call = fixture.records.find((r) => r.rpc === "tools/call");
    assert.equal(call.sessionId, sessionId, "follow-ups carry mcp-session-id");
    assert.equal(call.tokenLabel, "A");

    // Wrong-deck scope header is refused by the producer (403), surfaced sanitized.
    const wrongDeck = createWorkerSkillClient({ url: fixture.url, token: TOKEN_A, deckId: "deck-other", workspaceRoot: canonical });
    await assert.rejects(wrongDeck.verify(), (error) => error.code === "worker_skill_out_of_scope" && !error.message.includes(TOKEN_A));

    // Missing credential fails before any request reaches the fixture.
    const before = fixture.records.length;
    const noToken = createWorkerSkillClient({ url: fixture.url, token: null });
    await assert.rejects(noToken.verify(), (error) => error.code === "worker_skill_auth_missing");
    assert.equal(fixture.records.length, before);
  } finally {
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("production node service without agent-deck on PATH reads a permitted skill over HTTP with per-run auth", async () => {
  const root = tempRoot("prod");
  const workspace = join(root, "ws-prod");
  mkdirSync(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  const emptyBin = join(root, "empty-bin");
  mkdirSync(emptyBin, { recursive: true });
  const tokens = new Map([[TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: canonicalWorkspace, playbookId: "pb-prod", body: "PROD-SKILL-BODY" }]]);
  const fixture = await startWorkerMcpFixture(tokens);
  const plans = [];
  const logs = [];
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: join(root, "state"),
    log: () => {},
  });
  const controller = new AbortController();
  let nodePromise = null;
  try {
    const job = makeJob("job-http-prod-1", GOLDEN_VECTORS.deckReadonlyGrant.id, workspace);
    // The daemon runs on wall-clock time, so the golden vectors are
    // re-stamped fresh for this submit (shape unchanged).
    const now = Date.now();
    job.createdAt = now;
    const grant = {
      ...structuredClone(GOLDEN_VECTORS.deckReadonlyGrant),
      issuedAt: now,
      expiresAt: now + 3_600_000,
    };
    await service.dispatcher.submit({
      principal: { ownerId: job.owner.id },
      job,
      grant,
    });
    const spawnFn = httpRuntimeDouble({
      playbookByDeck: { [DECK_ID]: "pb-prod" },
      onPlan: (plan) => plans.push(plan),
    });
    nodePromise = runNodeService({
      name: "node-vps-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "state"),
      workspaces: [root],
      pollMs: 25,
      env: {
        HOME: root,
        PATH: emptyBin, // no agent-deck (and no runtime CLI) on PATH
        AGENT_DECK_WORKER_MCP_URL: fixture.url,
        AGENT_DECK_MCP_COMMAND: "agent-deck",
        // No AGENT_RUNNER_GRANT_REFERENCE node-wide fallback: HTTP mode
        // requires this run's claim-scoped credential (provider below).
      },
      runGrantCredentialFor: (claim) => (claim.jobId === job.id ? TOKEN_A : null),
      budget: createLinuxBudget(),
      spawnFn,
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: (line) => logs.push(String(line)),
    });
    nodePromise.catch(() => {});
    const deadline = Date.now() + 15_000;
    let status = null;
    while (Date.now() < deadline) {
      const record = await service.dispatcher.status({ principal: { ownerId: job.owner.id }, jobId: job.id }).catch(() => null);
      status = record?.status ?? record?.snapshot?.status ?? null;
      if (["completed", "failed", "canceled"].includes(status)) break;
      await sleep(50);
    }
    assert.equal(status, "completed");
    controller.abort();
    await nodePromise;
    assert.ok(logs.some((line) => line.includes("pulling from")));

    assert.equal(plans.length, 1);
    const plan = plans[0];
    const server = plan.mcpConfig.mcpServers["agent-deck"];
    assert.equal(server.command, undefined, "HTTP mode never invokes a local Deck CLI");
    assert.equal(server.url, fixture.url);
    assert.equal(server.headers.Authorization, "Bearer ${AGENT_DECK_RUN_TOKEN}");
    assert.equal(server.headers["x-agent-deck-deck-id"], DECK_ID);
    assert.equal(plan.env.AGENT_DECK_RUN_TOKEN, TOKEN_A, "per-run bearer reaches the child env only");
    assert.ok(!plan.argv.join(" ").includes(TOKEN_A), "no token in argv");
    assert.ok(!JSON.stringify(plan.mcpConfig).includes(TOKEN_A), "no token in MCP config");

    const result = JSON.parse(readFileSync(join(workspace, "result.json"), "utf8"));
    assert.equal(result.skillText, "PROD-SKILL-BODY", "runtime read the permitted skill over HTTP");
    assert.equal(result.mcpHasCommand, false);
    assert.equal(result.argvHasToken, false);

    const init = fixture.records.find((r) => r.rpc === "initialize");
    assert.equal(init.tokenLabel, "A");
    assert.equal(init.query, "");
    assert.ok(fixture.records.some((r) => r.rpc === "tools/call" && r.tokenLabel === "A"));
    assert.equal(fixture.sessions.size, 0, "every session (preflight + runtime) cleaned up");
    assert.ok(fixture.deletedSessions.length >= 2);
    assert.deepEqual(scanTreeForToken(workspace, TOKEN_A), [], "no token retained in workspace files");
    assert.ok(!logs.join("\n").includes(TOKEN_A), "no token in node logs");
    assert.ok(logs.some((line) => line.includes("Deck worker skills over HTTP")), "node logs the HTTP skill mode");
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("production node service runs two concurrent same-grant jobs on distinct per-run credentials", async () => {
  const root = tempRoot("prod-concurrent");
  const wsA = join(root, "ws-a");
  const wsB = join(root, "ws-b");
  mkdirSync(wsA, { recursive: true });
  mkdirSync(wsB, { recursive: true });
  const emptyBin = join(root, "empty-bin");
  mkdirSync(emptyBin, { recursive: true });
  const tokens = new Map([
    [TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: realpathSync(wsA), playbookId: "pb-a", body: "SKILL-FOR-A" }],
    [TOKEN_B, { label: "B", deckId: DECK_ID, workspaceRoot: realpathSync(wsB), playbookId: "pb-b", body: "SKILL-FOR-B" }],
  ]);
  const fixture = await startWorkerMcpFixture(tokens);
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: join(root, "state"),
    log: () => {},
  });
  const controller = new AbortController();
  let nodePromise = null;
  try {
    const now = Date.now();
    const jobs = [
      // Same grantId for both jobs: grants are reusable across jobs, so a
      // per-grant credential would hand both concurrent runs one bearer.
      // Only per-run (claim/job-scoped) credentials may authenticate them.
      { ...makeJob("job-prod-conc-a", "grant-shared", wsA), createdAt: now },
      { ...makeJob("job-prod-conc-b", "grant-shared", wsB), createdAt: now },
    ];
    for (const job of jobs) {
      const grant = {
        ...makeGrant(job.grantId),
        issuedAt: now,
        expiresAt: now + 3_600_000,
      };
      await service.dispatcher.submit({ principal: { ownerId: job.owner.id }, job, grant });
    }
    // Barrier: both runtime doubles must be inside their runs together, so
    // the two jobs genuinely overlap under the daemon's concurrency.
    let arrived = 0;
    let releaseBarrier;
    const barrierPromise = new Promise((resolve) => { releaseBarrier = resolve; });
    const barrier = async () => {
      arrived += 1;
      if (arrived >= 2) releaseBarrier();
      await Promise.race([barrierPromise, sleep(5_000)]);
    };
    const seen = [];
    const wrapped = async (plan, helpers) => {
      const playbookId = plan.env.AGENT_DECK_RUN_TOKEN === TOKEN_A ? "pb-a" : "pb-b";
      const double = httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: playbookId }, barrier, seen });
      return double(plan, helpers);
    };
    const logs = [];
    nodePromise = runNodeService({
      name: "node-vps-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "state"),
      workspaces: [root],
      pollMs: 25,
      env: {
        HOME: root,
        PATH: emptyBin, // no agent-deck on PATH
        AGENT_DECK_WORKER_MCP_URL: fixture.url,
        // Deliberately NO AGENT_RUNNER_GRANT_REFERENCES per-grant map and
        // NO node-wide AGENT_RUNNER_GRANT_REFERENCE: both are reusable
        // across jobs and must never authenticate an HTTP-mode run.
      },
      // Per-run credentials keyed by the claimed job (attempt), distinct
      // even though both jobs share one grantId.
      runGrantCredentialFor: (claim) => (
        claim.jobId === "job-prod-conc-a" ? TOKEN_A
          : claim.jobId === "job-prod-conc-b" ? TOKEN_B
            : null
      ),
      budget: createLinuxBudget(),
      spawnFn: wrapped,
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: (line) => logs.push(String(line)),
    });
    nodePromise.catch(() => {});
    const deadline = Date.now() + 15_000;
    const statuses = {};
    while (Date.now() < deadline) {
      let done = true;
      for (const job of jobs) {
        const record = await service.dispatcher.status({ principal: { ownerId: job.owner.id }, jobId: job.id }).catch(() => null);
        statuses[job.id] = record?.status ?? record?.snapshot?.status ?? null;
        if (!["completed", "failed", "canceled"].includes(statuses[job.id])) done = false;
      }
      if (done) break;
      await sleep(50);
    }
    controller.abort();
    await nodePromise;
    assert.equal(statuses["job-prod-conc-a"], "completed", JSON.stringify(statuses));
    assert.equal(statuses["job-prod-conc-b"], "completed", JSON.stringify(statuses));
    assert.equal(JSON.parse(readFileSync(join(wsA, "result.json"), "utf8")).skillText, "SKILL-FOR-A");
    assert.equal(JSON.parse(readFileSync(join(wsB, "result.json"), "utf8")).skillText, "SKILL-FOR-B");
    assert.deepEqual(seen.map((s) => s.token).sort(), [TOKEN_A, TOKEN_B].sort(), "each concurrent run carried only its own bearer");
    const initLabels = fixture.records.filter((r) => r.rpc === "initialize").map((r) => r.tokenLabel).sort();
    assert.deepEqual([...new Set(initLabels)], ["A", "B"], "preflight authenticated each run with its distinct per-run credential");
    assert.equal(fixture.sessions.size, 0, "every session cleaned up");
    assert.deepEqual(scanTreeForToken(wsA, TOKEN_B), []);
    assert.deepEqual(scanTreeForToken(wsB, TOKEN_A), []);
    assert.ok(!logs.join("\n").includes(TOKEN_A) && !logs.join("\n").includes(TOKEN_B), "no token in node logs");
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("worker honors a per-claim grant credential carried on the authenticated claim", async () => {
  const root = tempRoot("claim-cred");
  const wsA = join(root, "ws-a");
  mkdirSync(wsA, { recursive: true });
  const tokens = new Map([
    [TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: realpathSync(wsA), playbookId: "pb-a", body: "SKILL-FOR-A" }],
  ]);
  const fixture = await startWorkerMcpFixture(tokens);
  const dispatcher = createJobDispatcher({ path: ":memory:", now: () => GOLDEN_VECTORS.deckReadonlyJob.createdAt });
  try {
    const binding = resolveWorkerSkillBinding({ AGENT_DECK_WORKER_MCP_URL: fixture.url });
    const { pull, worker } = await setupHttpWorker({
      root,
      dispatcher,
      binding,
      grantReferences: {},
      spawnFn: httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: "pb-a" } }),
    });
    const job = makeJob("job-claim-cred-1", "grant-a", wsA);
    const claim = await submitAndClaim({ dispatcher, pull, job, grant: makeGrant("grant-a") });
    // The claim carries this run's scoped credential; no grantReferences
    // entry and no node-wide fallback exist for this job.
    const outcome = await worker.runClaimed({ ...claim, grantRef: TOKEN_A });
    assert.equal(outcome.status, "completed", JSON.stringify(outcome.skillPreflight));
    assert.equal(JSON.parse(readFileSync(join(wsA, "result.json"), "utf8")).skillText, "SKILL-FOR-A");
    assert.equal(fixture.sessions.size, 0);
    dispatcher.close();
  } finally {
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("production HTTP mode rejects the shared node-wide and per-grant fallbacks with no claim-scoped credential", async () => {
  const root = tempRoot("prod-shared-fallback");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const emptyBin = join(root, "empty-bin");
  mkdirSync(emptyBin, { recursive: true });
  // TOKEN_A would be fully valid over HTTP — if either shared fallback
  // (node-wide AGENT_RUNNER_GRANT_REFERENCE, or the per-grant
  // AGENT_RUNNER_GRANT_REFERENCES map) were consulted, this run would
  // authenticate and spawn. HTTP mode must fail closed instead.
  const tokens = new Map([[TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: realpathSync(workspace), playbookId: "pb-shared", body: "SHARED-SKILL" }]]);
  const fixture = await startWorkerMcpFixture(tokens);
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: join(root, "state"),
    log: () => {},
  });
  const controller = new AbortController();
  let nodePromise = null;
  let spawns = 0;
  try {
    const now = Date.now();
    const job = { ...makeJob("job-prod-shared-1", "grant-shared", workspace), createdAt: now };
    const grant = { ...makeGrant("grant-shared"), issuedAt: now, expiresAt: now + 3_600_000 };
    await service.dispatcher.submit({ principal: { ownerId: job.owner.id }, job, grant });
    nodePromise = runNodeService({
      name: "node-vps-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "state"),
      workspaces: [root],
      pollMs: 25,
      env: {
        HOME: root,
        PATH: emptyBin,
        AGENT_DECK_WORKER_MCP_URL: fixture.url,
        AGENT_RUNNER_GRANT_REFERENCE: TOKEN_A,
        AGENT_RUNNER_GRANT_REFERENCES: JSON.stringify({ "grant-shared": TOKEN_A }),
        AGENT_DECK_WORKER_MCP_TOKEN: TOKEN_A,
      },
      // No runGrantCredentialFor, and the production claim carries no
      // credential: nothing run-scoped exists to authenticate with.
      budget: createLinuxBudget(),
      spawnFn: async () => { spawns += 1; return { exitCode: 0, lines: [] }; },
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: () => {},
    });
    nodePromise.catch(() => {});
    const statuses = await waitForTerminalStatuses(service, [job]);
    controller.abort();
    await nodePromise;
    assert.equal(statuses[job.id], "failed", "shared fallbacks must not authenticate an HTTP-mode run");
    assert.equal(spawns, 0, "no spawn when only shared credentials exist");
    assert.equal(fixture.records.filter((r) => r.rpc === "initialize").length, 0, "endpoint never contacted with a shared bearer");
    assert.equal(fixture.sessions.size, 0);
    assert.equal(existsSync(join(workspace, "result.json")), false);
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("production HTTP mode fails a concurrent run whose per-run credential duplicates another live run", async () => {
  const root = tempRoot("prod-dup-cred");
  const wsA = join(root, "ws-a");
  const wsB = join(root, "ws-b");
  mkdirSync(wsA, { recursive: true });
  mkdirSync(wsB, { recursive: true });
  const emptyBin = join(root, "empty-bin");
  mkdirSync(emptyBin, { recursive: true });
  const tokens = new Map([[TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: realpathSync(wsA), playbookId: "pb-a", body: "SKILL-FOR-A" }]]);
  const fixture = await startWorkerMcpFixture(tokens);
  const service = await startDispatcherService({
    bind: "127.0.0.1:0",
    stateDir: join(root, "state"),
    log: () => {},
  });
  const controller = new AbortController();
  let nodePromise = null;
  try {
    const now = Date.now();
    const jobs = [
      { ...makeJob("job-prod-dup-a", "grant-shared", wsA), createdAt: now },
      { ...makeJob("job-prod-dup-b", "grant-shared", wsB), createdAt: now },
    ];
    for (const job of jobs) {
      const grant = { ...makeGrant("grant-shared"), issuedAt: now, expiresAt: now + 3_600_000 };
      await service.dispatcher.submit({ principal: { ownerId: job.owner.id }, job, grant });
    }
    const plans = [];
    nodePromise = runNodeService({
      name: "node-vps-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir: join(root, "state"),
      workspaces: [root],
      pollMs: 25,
      env: {
        HOME: root,
        PATH: emptyBin,
        AGENT_DECK_WORKER_MCP_URL: fixture.url,
      },
      // Misprovisioned provider: both same-grant runs would share one
      // bearer. The daemon must let only the first live run use it.
      runGrantCredentialFor: () => TOKEN_A,
      budget: createLinuxBudget(),
      spawnFn: httpRuntimeDouble({
        playbookByDeck: { [DECK_ID]: "pb-a" },
        barrier: async () => { await sleep(300); },
        onPlan: (plan) => plans.push(plan),
      }),
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: () => {},
    });
    nodePromise.catch(() => {});
    const statuses = await waitForTerminalStatuses(service, jobs);
    controller.abort();
    await nodePromise;
    assert.deepEqual(
      Object.values(statuses).sort(),
      ["completed", "failed"],
      `exactly one live run may hold a given bearer, got ${JSON.stringify(statuses)}`,
    );
    assert.equal(plans.length, 1, "the duplicate-credential run never spawned");
    assert.equal(fixture.records.filter((r) => r.rpc === "initialize").length, 2, "only the winning run initialized (preflight + runtime)");
    assert.equal(fixture.sessions.size, 0, "every session cleaned up");
  } finally {
    controller.abort();
    if (nodePromise) await nodePromise.catch(() => {});
    await service.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

test("missing, expired, redirected and unavailable worker endpoints fail closed with sanitized errors, no spawn, no fallback", async () => {
  const root = tempRoot("failclosed");
  const workspace = join(root, "ws");
  mkdirSync(workspace, { recursive: true });
  const tokens = new Map([
    [TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: realpathSync(workspace), playbookId: "pb-1", body: "SKILL" }],
    [TOKEN_EXPIRED, { label: "EXPIRED", deckId: DECK_ID, workspaceRoot: realpathSync(workspace), playbookId: "pb-1", body: "SKILL", expired: true }],
  ]);
  const fixture = await startWorkerMcpFixture(tokens);
  // A port that is now closed, for the unavailable case.
  const closedPort = fixture.port;
  const cases = [];
  try {
    const runCase = async ({ label, bindingEnv, grantReferences, configure, expectCode, expectReason }) => {
      const dispatcher = createJobDispatcher({ path: ":memory:", now: () => GOLDEN_VECTORS.deckReadonlyJob.createdAt });
      let spawns = 0;
      const binding = resolveWorkerSkillBinding(bindingEnv);
      const { pull, worker } = await setupHttpWorker({
        root,
        dispatcher,
        binding,
        grantReferences,
        spawnFn: async () => { spawns += 1; return { exitCode: 0, lines: [] }; },
      });
      const job = makeJob(`job-${label}`, label === "missing" ? "grant-deck-readonly-1" : "grant-deck-readonly-1", workspace);
      configure?.();
      const claim = await submitAndClaim({ dispatcher, pull, job, grant: makeGrant(job.grantId) });
      const outcome = await worker.runClaimed(claim);
      assert.equal(outcome.status, "failed", label);
      assert.equal(spawns, 0, `${label}: adapter never spawned, no stdio fallback`);
      assert.match(outcome.reason ?? "", expectReason, label);
      if (expectCode) assert.equal(outcome.skillPreflight?.code, expectCode, label);
      for (const token of [TOKEN_A, TOKEN_B, TOKEN_EXPIRED]) {
        assert.ok(!JSON.stringify(outcome).includes(token), `${label}: outcome carries no token`);
      }
      cases.push(label);
      dispatcher.close();
    };

    await runCase({
      label: "missing",
      bindingEnv: { AGENT_DECK_WORKER_MCP_URL: fixture.url },
      grantReferences: {},
      expectReason: /AGENT_DECK_RUN_TOKEN/,
    });
    await runCase({
      label: "expired",
      bindingEnv: { AGENT_DECK_WORKER_MCP_URL: fixture.url },
      grantReferences: { "grant-deck-readonly-1": TOKEN_EXPIRED },
      expectCode: "worker_skill_auth_rejected",
      expectReason: /GRANT_REQUIRED/,
    });
    await runCase({
      label: "redirect",
      bindingEnv: { AGENT_DECK_WORKER_MCP_URL: fixture.url },
      grantReferences: { "grant-deck-readonly-1": TOKEN_A },
      configure: () => { fixture.mode = "redirect"; },
      expectCode: "worker_skill_redirect",
      expectReason: /redirect/i,
    });
    fixture.mode = "ok";
    await fixture.close();
    await runCase({
      label: "unavailable",
      bindingEnv: { AGENT_DECK_WORKER_MCP_URL: `http://127.0.0.1:${closedPort}/mcp` },
      grantReferences: { "grant-deck-readonly-1": TOKEN_A },
      expectCode: "worker_skill_unavailable",
      expectReason: /unavailable/,
    });
    assert.deepEqual(cases.sort(), ["expired", "missing", "redirect", "unavailable"]);
    assert.ok(fixture.records.every((r) => r.query === ""), "tokens never in URLs in any case");
    assert.equal(fixture.sessions.size, 0);
  } finally {
    fixture.mode = "ok";
    await fixture.close().catch(() => {});
    rmSync(root, { recursive: true, force: true });
  }
});

test("concurrent runs use distinct scoped credentials; sessions cleaned up after exit and cancellation", async () => {
  const root = tempRoot("concurrent");
  const wsA = join(root, "ws-a");
  const wsB = join(root, "ws-b");
  mkdirSync(wsA, { recursive: true });
  mkdirSync(wsB, { recursive: true });
  const tokens = new Map([
    [TOKEN_A, { label: "A", deckId: DECK_ID, workspaceRoot: realpathSync(wsA), playbookId: "pb-a", body: "SKILL-FOR-A" }],
    [TOKEN_B, { label: "B", deckId: DECK_ID, workspaceRoot: realpathSync(wsB), playbookId: "pb-b", body: "SKILL-FOR-B" }],
  ]);
  const fixture = await startWorkerMcpFixture(tokens);
  const dispatcher = createJobDispatcher({ path: ":memory:", now: () => GOLDEN_VECTORS.deckReadonlyJob.createdAt });
  try {
    const binding = resolveWorkerSkillBinding({ AGENT_DECK_WORKER_MCP_URL: fixture.url });
    // Barrier: both runtime doubles must be inside their runs together.
    let arrived = 0;
    let releaseBarrier;
    const barrierPromise = new Promise((resolve) => { releaseBarrier = resolve; });
    const barrier = async () => {
      arrived += 1;
      if (arrived >= 2) releaseBarrier();
      await Promise.race([barrierPromise, sleep(5_000)]);
    };
    const seen = [];
    // Each run's double reads the playbook its own bearer is scoped to.
    const wrapped = async (plan, helpers) => {
      const playbookId = plan.env.AGENT_DECK_RUN_TOKEN === TOKEN_A ? "pb-a" : "pb-b";
      const double = httpRuntimeDouble({ playbookByDeck: { [DECK_ID]: playbookId }, barrier, seen });
      return double(plan, helpers);
    };
    const { pull, worker } = await setupHttpWorker({
      root,
      dispatcher,
      binding,
      grantReferences: { "grant-a": TOKEN_A, "grant-b": TOKEN_B },
      spawnFn: wrapped,
    });
    const jobA = makeJob("job-conc-a", "grant-a", wsA);
    const jobB = makeJob("job-conc-b", "grant-b", wsB);
    const claimA = await submitAndClaim({ dispatcher, pull, job: jobA, grant: makeGrant("grant-a") });
    const claimB = await submitAndClaim({ dispatcher, pull, job: jobB, grant: makeGrant("grant-b") });
    const [outcomeA, outcomeB] = await Promise.all([worker.runClaimed(claimA), worker.runClaimed(claimB)]);
    assert.equal(outcomeA.status, "completed", JSON.stringify(outcomeA.skillPreflight));
    assert.equal(outcomeB.status, "completed", JSON.stringify(outcomeB.skillPreflight));
    assert.equal(JSON.parse(readFileSync(join(wsA, "result.json"), "utf8")).skillText, "SKILL-FOR-A");
    assert.equal(JSON.parse(readFileSync(join(wsB, "result.json"), "utf8")).skillText, "SKILL-FOR-B");
    assert.deepEqual(seen.map((s) => s.token).sort(), [TOKEN_A, TOKEN_B].sort(), "each run carried only its own bearer into its child env");
    assert.ok(seen.every((s) => s.argvHasToken === false));
    // Fixture-side: no session ever mixed bearers; cross-run follow-up is 401.
    const calls = fixture.records.filter((r) => r.rpc === "tools/call");
    assert.deepEqual(calls.map((r) => r.tokenLabel).sort(), ["A", "B"]);
    assert.equal(fixture.sessions.size, 0, "both runs' sessions (preflight + runtime) deleted");
    assert.ok(fixture.deletedSessions.length >= 4);
    assert.deepEqual(scanTreeForToken(wsA, TOKEN_B), []);
    assert.deepEqual(scanTreeForToken(wsB, TOKEN_A), []);

    // Cancellation: runtime double blocks on the abort signal, its session
    // is DELETEd in its cleanup, and the preflight session is already gone.
    const seenCancel = [];
    const cancelSpawn = httpRuntimeDouble({
      playbookByDeck: { [DECK_ID]: "pb-a" },
      blockOnSignal: true,
      seen: seenCancel,
    });
    const dispatcher2 = createJobDispatcher({ path: ":memory:", now: () => GOLDEN_VECTORS.deckReadonlyJob.createdAt });
    const second = await setupHttpWorker({
      root,
      dispatcher: dispatcher2,
      binding,
      grantReferences: { "grant-a": TOKEN_A },
      spawnFn: cancelSpawn,
    });
    const jobC = makeJob("job-cancel-1", "grant-a", wsA);
    const claimC = await submitAndClaim({ dispatcher: dispatcher2, pull: second.pull, job: jobC, grant: makeGrant("grant-a") });
    const deletesBefore = fixture.deletedSessions.length;
    const runPromise = second.worker.runClaimed(claimC);
    for (let i = 0; i < 100 && seenCancel.length === 0; i += 1) await sleep(20);
    assert.equal(seenCancel.length, 1, "canceled run reached the runtime");
    assert.equal(second.worker.cancel(jobC.id), true);
    const outcomeC = await runPromise;
    assert.equal(outcomeC.status, "canceled");
    assert.ok(fixture.deletedSessions.length > deletesBefore, "session cleanup ran after cancellation");
    assert.equal(fixture.sessions.size, 0, "no live sessions remain after cancellation");
    dispatcher2.close();
  } finally {
    dispatcher.close();
    await fixture.close();
    rmSync(root, { recursive: true, force: true });
  }
});

/**
 * Fake local-mode Deck MCP endpoint: initialize either rejects the job's
 * deck header (404, Deck's own message) or accepts it and issues a
 * session that the preflight must DELETE on close. No bearer is involved
 * in local mode.
 */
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
  const controller = new AbortController();
  let nodePromise = null;
  const plans = [];
  try {
    const now = Date.now();
    const job = { ...makeJob("job-local-preflight-1", GOLDEN_VECTORS.deckReadonlyGrant.id, workspace), createdAt: now };
    const grant = { ...structuredClone(GOLDEN_VECTORS.deckReadonlyGrant), issuedAt: now, expiresAt: now + 3_600_000 };
    await service.dispatcher.submit({ principal: { ownerId: job.owner.id }, job, grant });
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
    const failedStatus = await service.dispatcher.status({ principal: { ownerId: job.owner.id }, jobId: job.id });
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
    const job2 = { ...makeJob("job-local-preflight-2", GOLDEN_VECTORS.deckReadonlyGrant.id, workspace), createdAt: now };
    await service.dispatcher.submit({ principal: { ownerId: job2.owner.id }, job: job2, grant });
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
