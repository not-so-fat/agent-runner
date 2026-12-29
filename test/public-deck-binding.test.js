// Public Deck binding proof (NOT-1671): one public worker reads a skill
// through a local Deck, from a clean install of the packed tarball only.
//
// The packed `@not-so-fat/agent-runner` tarball is installed offline into a
// fresh consumer directory (--ignore-scripts, empty npm cache). Everything
// after that runs through the installed package's documented interfaces
// only: the `agent-runner deck-key` operator CLI (key read from stdin), the
// leader grant registry + worker-deck policy (`grants` / `workerDecks`),
// `AGENT_RUNNER_DECK_MCP_URL` node wiring (`runNodeService`), and the
// claim-carried Deck key that reaches the runtime as an env-template
// bearer. A loopback fake Deck MCP server stands in for the public Agent
// Deck distribution on this machine: it seeds one harmless skill whose body
// carries a fresh per-run sentinel, accepts only the bound claim key for
// the bound deck/workspace, and records redacted read evidence (token
// labels only, never key material).
//
// Positive leg: a completed job returns the sentinel skill text and the
// Deck evidence shows the bound read. Negative legs: with the worker-deck
// grant removed the submit is refused before anything is stored, and with
// the standing Deck key removed the claim is bearer-free, Deck refuses
// GRANT_REQUIRED, the job fails deck_bind_failed, no runtime spawns and no
// skill content is returned.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const VERSION = JSON.parse(readFileSync(join(root, "package.json"), "utf8")).version;

function npmEnv(cacheDir) {
  return {
    ...process.env,
    npm_config_cache: cacheDir,
    npm_config_update_notifier: "false",
    HOME: cacheDir,
  };
}

function tempDir(prefix) {
  return mkdtempSync(join(tmpdir(), prefix));
}

/**
 * Harness body, serialized into the clean consumer directory and run there
 * against the installed package only. It must not import repo-relative
 * paths: every capability arrives through `pkg` (the installed
 * `@not-so-fat/agent-runner` subpaths) or node builtins passed in.
 */
async function harnessMain(pkg) {
  const { createServer } = pkg.nodeHttp;
  const { spawnSync: spawn } = pkg.nodeChild;
  const { mkdirSync: mkdir, writeFileSync: write, readFileSync: read, rmSync: rm, existsSync: exists } = pkg.nodeFs;
  const { join: joinPath } = pkg.nodePath;
  const { realpathSync } = pkg.nodeFs;

  const {
    startDispatcherService, runNodeService,
  } = pkg.service;
  const { PROTOCOL_VERSION } = pkg.protocol;
  const { createLinuxBudget } = pkg.linuxBudget;
  const { discoverLocalCapabilities } = pkg.adapters;

  const cfg = pkg.cfg;
  const CALLER = { id: "11111111-1111-4111-8111-111111111111", name: "leader" };
  const WORKER = { id: "22222222-2222-4222-8222-222222222222", name: "worker" };
  const PLAYBOOK_ID = "pb-public-sentinel";
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  const rootDir = cfg.workRoot;
  const stateDir = joinPath(rootDir, "state");
  const workspace = joinPath(rootDir, "ws");
  mkdir(workspace, { recursive: true });
  const canonicalWorkspace = realpathSync(workspace);
  mkdir(joinPath(rootDir, "scratch"), { recursive: true });

  // --- Isolated local Deck fixture: one harmless seeded skill. ----------
  const records = [];
  const sessions = new Map();
  let sessionCounter = 0;
  const envelope = (res, status, message) => {
    res.writeHead(status, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", error: { code: -32001, message }, id: null }));
  };
  const deckServer = createServer(async (req, res) => {
    const url = new URL(req.url, "http://fixture.invalid");
    let raw = "";
    for await (const chunk of req) raw += chunk;
    let body = null;
    try { body = raw ? JSON.parse(raw) : null; } catch { body = null; }
    const auth = /^Bearer (.+)$/.exec(req.headers.authorization ?? "")?.[1] ?? null;
    const tokenLabel = auth === cfg.claimKey ? "bound" : auth ? "unknown" : "none";
    const record = {
      method: req.method,
      rpc: body?.method ?? null,
      tokenLabel,
      deckHeader: req.headers["x-agent-deck-deck-id"] ?? null,
      workspaceHeader: req.headers["x-agent-deck-workspace"] ?? null,
    };
    records.push(record);
    if (url.pathname !== "/mcp") return envelope(res, 404, "NOT_FOUND");
    if (req.method === "DELETE") {
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end("{}");
    }
    if (record.rpc === "initialize") {
      if (tokenLabel !== "bound") return envelope(res, 401, "GRANT_REQUIRED");
      if (record.deckHeader !== WORKER.id) return envelope(res, 403, "RESOURCE_OUT_OF_SCOPE");
      if (record.workspaceHeader !== canonicalWorkspace) return envelope(res, 403, "RESOURCE_OUT_OF_SCOPE");
      const id = `sess-${++sessionCounter}`;
      sessions.set(id, auth);
      res.writeHead(200, { "Content-Type": "application/json", "mcp-session-id": id });
      return res.end(JSON.stringify({
        jsonrpc: "2.0", id: body.id,
        result: { protocolVersion: "2024-11-05", capabilities: { tools: {} }, serverInfo: { name: "agent-deck-public-fixture", version: "1.0.0" } },
      }));
    }
    if (record.rpc === "notifications/initialized") { res.writeHead(202); return res.end(); }
    const session = req.headers["mcp-session-id"] ? sessions.get(req.headers["mcp-session-id"]) : null;
    if (!session || session !== auth) return envelope(res, 401, "GRANT_REQUIRED");
    if (record.rpc === "tools/list") {
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { tools: [{ name: "get_playbook" }] } }));
    }
    if (record.rpc === "tools/call") {
      if (body.params?.name !== "get_playbook") return envelope(res, 403, "PROFILE_DENIED");
      const wanted = body.params?.arguments?.playbook_id === PLAYBOOK_ID;
      res.writeHead(200, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({
        jsonrpc: "2.0", id: body.id,
        result: { content: [{ type: "text", text: wanted ? cfg.skillBody : "unknown playbook" }], isError: !wanted },
      }));
    }
    return envelope(res, 400, "BAD_REQUEST");
  });
  await new Promise((resolve) => deckServer.listen(0, "127.0.0.1", resolve));
  const deckUrl = `http://127.0.0.1:${deckServer.address().port}/mcp`;

  const evidence = { records, positive: {}, negativePolicy: {}, negativeKey: {} };
  const dispatcherLogs = [];
  const service = await startDispatcherService({
    bind: "127.0.0.1:0", stateDir, log: (line) => dispatcherLogs.push(String(line)),
    dispatcherHost: cfg.platform === "darwin" ? "mac" : "vps",
  });
  const dbPath = joinPath(stateDir, "dispatcher.db");

  const deckKey = (verb, extra = []) => spawn(
    process.execPath, [cfg.binPath, "deck-key", verb, "--db", dbPath, ...extra],
    { encoding: "utf8", input: verb === "set" ? `${cfg.claimKey}\n` : undefined, timeout: 30_000 },
  );

  const ALL_RUNTIME_CAPABILITIES = discoverLocalCapabilities({
    env: { PATH: "/usr/bin:/bin", HOME: rootDir, ANTHROPIC_API_KEY: "fixture", OPENAI_API_KEY: "fixture", CURSOR_API_KEY: "fixture" },
    binaryAvailable: () => true,
    fileExists: () => false,
  });

  // Runtime double: consumes the launch plan's HTTP MCP entry exactly as a
  // real runtime would (expand header templates from the child env, read
  // the seeded playbook, close the session) and writes result.json.
  const spawnFn = async (plan) => {
    const server = plan.mcpConfig?.mcpServers?.["agent-deck"];
    const headers = { "Content-Type": "application/json", Accept: "application/json, text/event-stream" };
    for (const [key, value] of Object.entries(server?.headers ?? {})) {
      headers[key] = String(value).replace(/\$\{([A-Za-z_][A-Za-z0-9_]*)\}/g, (_, name) => plan.env[name] ?? "");
    }
    let sessionId = null;
    let skillText = null;
    try {
      const init = await fetch(server.url, {
        method: "POST", headers,
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2024-11-05", capabilities: {}, clientInfo: { name: "agent-runner", version: PROTOCOL_VERSION } } }),
      });
      sessionId = init.headers.get("mcp-session-id");
      await init.text();
      const follow = { ...headers, "mcp-session-id": sessionId };
      await fetch(server.url, { method: "POST", headers: follow, body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" }) });
      const call = await fetch(server.url, {
        method: "POST", headers: follow,
        body: JSON.stringify({ jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "get_playbook", arguments: { playbook_id: PLAYBOOK_ID } } }),
      });
      const payload = await call.json();
      skillText = payload?.result?.content?.[0]?.text ?? null;
    } finally {
      if (sessionId) await fetch(server.url, { method: "DELETE", headers: { ...headers, "mcp-session-id": sessionId } }).catch(() => {});
    }
    write(joinPath(plan.cwd, "result.json"), `${JSON.stringify({ skillText })}\n`);
    return {
      exitCode: 0,
      lines: [`{"type":"system","subtype":"init","session_id":"session-public-1"}\n{"type":"result","subtype":"success","result":"Done.","session_id":"session-public-1"}\n`],
    };
  };

  async function runThroughNode(job, grant) {
    const controller = new AbortController();
    const nodeLogs = [];
    const nodePromise = runNodeService({
      name: "node-mac-1",
      endpoint: `127.0.0.1:${service.address.port}`,
      stateDir,
      workspaces: [rootDir],
      pollMs: 25,
      env: { HOME: rootDir, PATH: "/usr/bin:/bin", AGENT_RUNNER_DECK_MCP_URL: deckUrl },
      budget: createLinuxBudget(),
      spawnFn,
      capabilityDiscovery: () => structuredClone(ALL_RUNTIME_CAPABILITIES),
      signal: controller.signal,
      log: (line) => nodeLogs.push(String(line)),
    });
    nodePromise.catch(() => {});
    try {
      const deadline = Date.now() + 20_000;
      let status = null;
      while (Date.now() < deadline) {
        status = await service.dispatcher.status({ principal: { ownerId: "leader:personal" }, jobId: job.id }).catch(() => null);
        const value = status?.status ?? status?.snapshot?.status ?? null;
        if (["completed", "failed", "canceled"].includes(value)) break;
        await sleep(50);
      }
      return { status, nodeLogs };
    } finally {
      controller.abort();
      await nodePromise.catch(() => {});
    }
  }

  const makeJob = (id) => ({
    contractVersion: "2.0.0",
    id,
    clientId: "claude",
    mode: "readonly",
    deckId: WORKER.id,
    workspace: { path: workspace },
    prompt: "Read the bound deck skill.",
    wakeTarget: `wake-${id}`,
  });

  try {
    // Documented operator path: seed the standing Deck key through the
    // installed `deck-key` CLI (key on stdin, never argv).
    const seeded = deckKey("set", ["--deck", WORKER.id]);
    evidence.deckKeySetStatus = seeded.status;
    if (seeded.status !== 0) throw new Error(`deck-key set failed: ${String(seeded.stderr ?? "").slice(0, 400)}`);

    // Documented grants: leader grant bound to the caller deck, worker
    // approved for that caller in the worker-deck policy.
    const issued = service.grants.issue({
      ownerId: "leader:personal", deckIds: [CALLER.id, WORKER.id], callerId: CALLER.id, callerName: CALLER.name,
    });
    const grant = service.grants.authenticate({
      ownerId: "leader:personal", grantId: issued.grantId, reference: issued.reference,
    });
    service.dispatcher.workerDecks.replace({ caller: CALLER, workers: [WORKER] });

    // Positive leg: one authorized local job reads the seeded skill.
    const resultPath = joinPath(workspace, "result.json");
    const job1 = makeJob("job-public-positive");
    await service.dispatcher.submit({ principal: { ownerId: "leader:personal" }, job: job1, grant });
    const positive = await runThroughNode(job1, grant);
    evidence.positive.status = positive.status?.status ?? positive.status?.snapshot?.status ?? null;
    evidence.positive.failureCode = positive.status?.failure?.code ?? null;
    evidence.positive.skillText = exists(resultPath) ? JSON.parse(read(resultPath, "utf8")).skillText : null;
    evidence.positive.recordsAfter = records.length;

    // Negative leg A: grant removed (worker no longer approved for the
    // caller). Admission must refuse and store nothing.
    service.dispatcher.workerDecks.replace({ caller: CALLER, workers: [] });
    try {
      await service.dispatcher.submit({ principal: { ownerId: "leader:personal" }, job: makeJob("job-public-no-policy"), grant });
      evidence.negativePolicy.submitted = true;
    } catch (error) {
      evidence.negativePolicy.submitted = false;
      evidence.negativePolicy.code = error.code ?? null;
    }
    evidence.negativePolicy.recordsAfter = records.length;

    // Negative leg B: Deck grant removed (standing key removed after
    // submit, before the node claims, so the claim is bearer-free).
    service.dispatcher.workerDecks.replace({ caller: CALLER, workers: [WORKER] });
    const job3 = makeJob("job-public-no-key");
    await service.dispatcher.submit({ principal: { ownerId: "leader:personal" }, job: job3, grant });
    const removed = deckKey("remove", ["--deck", WORKER.id]);
    evidence.negativeKey.removeStatus = removed.status;
    if (resultPath && exists(resultPath)) rm(resultPath, { force: true });
    const recordsBeforeNegative = records.length;
    const negative = await runThroughNode(job3, grant);
    evidence.negativeKey.status = negative.status?.status ?? negative.status?.snapshot?.status ?? null;
    evidence.negativeKey.failureCode = negative.status?.failure?.code ?? null;
    evidence.negativeKey.failureReason = negative.status?.failure?.reason ?? null;
    evidence.negativeKey.resultExists = exists(resultPath);
    evidence.negativeKey.skillText = exists(resultPath) ? JSON.parse(read(resultPath, "utf8")).skillText : null;
    evidence.negativeKey.newRecords = records.slice(recordsBeforeNegative);
    evidence.nodeLogsCarryClaimKey = false;
    if (JSON.stringify({ logs: positive.nodeLogs, negative: negative.nodeLogs, dispatcherLogs }).includes(cfg.claimKey)) {
      evidence.nodeLogsCarryClaimKey = true;
    }
  } finally {
    await service.close().catch(() => {});
    await new Promise((resolve) => deckServer.close(resolve));
  }
  return evidence;
}

function writeHarness(consumerDir, cfg) {
  const prelude = [
    `import { startDispatcherService, runNodeService } from "@not-so-fat/agent-runner/service";`,
    `import { PROTOCOL_VERSION } from "@not-so-fat/agent-runner/protocol";`,
    `import { createLinuxBudget } from "@not-so-fat/agent-runner/linux-budget";`,
    `import { discoverLocalCapabilities } from "@not-so-fat/agent-runner/adapters";`,
    `import { createServer } from "node:http";`,
    `import { spawnSync } from "node:child_process";`,
    `import { existsSync, mkdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";`,
    `import { join } from "node:path";`,
    `const pkg = {`,
    `  service: { startDispatcherService, runNodeService },`,
    `  protocol: { PROTOCOL_VERSION },`,
    `  linuxBudget: { createLinuxBudget },`,
    `  adapters: { discoverLocalCapabilities },`,
    `  nodeHttp: { createServer },`,
    `  nodeChild: { spawnSync },`,
    `  nodeFs: { existsSync, mkdirSync, readFileSync, realpathSync, rmSync, writeFileSync },`,
    `  nodePath: { join },`,
    `  cfg: ${JSON.stringify(cfg)},`,
    `};`,
    `const evidence = await (${harnessMain.toString()})(pkg);`,
    `process.stdout.write(JSON.stringify(evidence));`,
    ``,
  ].join("\n");
  const harnessPath = join(consumerDir, "harness.mjs");
  writeFileSync(harnessPath, prelude);
  return harnessPath;
}

test("clean install: one public job reads the bound Deck skill sentinel to completion; removed grants return no skill content", { timeout: 180_000 }, () => {
  const dir = tempDir("agent-runner-public-deck-");
  const cacheDir = join(dir, "npm-cache");
  try {
    // Pack from tracked files and install the tarball offline, like a
    // stranger: empty cache, --ignore-scripts, no repo checkout at runtime.
    const packOut = spawnSync("npm", ["pack", "--json", "--pack-destination", dir], {
      cwd: root, encoding: "utf8", env: npmEnv(cacheDir), timeout: 60_000,
    });
    assert.equal(packOut.status, 0, packOut.stderr);
    const [pack] = JSON.parse(packOut.stdout);
    const packedPaths = pack.files.map((file) => file.path.replace(/^package\//, ""));
    for (const file of packedPaths) {
      assert.ok(!file.startsWith("private/"), `pack must not ship private path ${file}`);
    }
    const tarball = join(dir, pack.filename);

    const consumerDir = join(dir, "consumer");
    mkdirSync(consumerDir, { recursive: true });
    writeFileSync(join(consumerDir, "package.json"), JSON.stringify({ name: "public-deck-consumer", version: "0.0.0", private: true, type: "module" }));
    const install = spawnSync("npm", ["install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund", tarball], {
      cwd: consumerDir, encoding: "utf8", env: npmEnv(cacheDir), timeout: 60_000,
    });
    assert.equal(install.status, 0, install.stderr);

    const installedRoot = join(consumerDir, "node_modules", "@not-so-fat", "agent-runner");
    assert.equal(existsSync(join(installedRoot, "private")), false, "installed package carries no private/ directory");
    for (const required of ["src/deck-mcp.js", "src/deck-keys.js", "bin/agent-runner.js"]) {
      assert.ok(existsSync(join(installedRoot, required)), `installed package missing ${required}`);
    }
    const version = spawnSync(join(consumerDir, "node_modules", ".bin", "agent-runner"), ["--version"], { encoding: "utf8", timeout: 15_000 });
    assert.equal(version.status, 0, version.stderr);
    assert.equal(version.stdout.trim(), VERSION);

    const sentinel = `PUBLIC-DECK-SENTINEL-${randomUUID()}`;
    const claimKey = `adg_public-test-${randomUUID()}`;
    const workRoot = join(dir, "work");
    mkdirSync(workRoot, { recursive: true });
    const cfg = {
      binPath: join(installedRoot, "bin", "agent-runner.js"),
      claimKey,
      platform: process.platform,
      skillBody: `harmless public skill ${sentinel}`,
      workRoot,
    };
    const harnessPath = writeHarness(consumerDir, cfg);
    const run = spawnSync(process.execPath, [harnessPath], {
      cwd: consumerDir, encoding: "utf8", timeout: 120_000,
      env: { ...process.env, HOME: dir, npm_config_cache: cacheDir },
    });
    assert.equal(run.status, 0, `harness failed: ${String(run.stderr ?? "").slice(0, 2000)}\n${String(run.stdout ?? "").slice(0, 500)}`);
    const evidence = JSON.parse(run.stdout.trim().split("\n").at(-1));

    // Redacted evidence: the raw claim key appears nowhere the harness
    // published (Deck records carry token labels only, no logs carry it).
    assert.ok(!JSON.stringify(evidence).includes(claimKey), "evidence must never carry the raw Deck claim key");
    assert.equal(evidence.nodeLogsCarryClaimKey, false, "node/dispatcher logs must never carry the claim key");
    assert.equal(evidence.deckKeySetStatus, 0, "installed deck-key CLI seeded the standing key");

    // Positive: completed terminal status, sentinel skill text returned,
    // and Deck saw the bound initialize + tools/call for the worker deck.
    assert.equal(evidence.positive.status, "completed", JSON.stringify(evidence.positive?.failureCode ?? evidence.positive));
    assert.match(evidence.positive.skillText ?? "", new RegExp(sentinel.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")));
    const positiveCalls = evidence.records.slice(0, evidence.positive.recordsAfter);
    assert.ok(positiveCalls.some((r) => r.rpc === "initialize" && r.tokenLabel === "bound"), "Deck evidence shows a bound initialize");
    assert.ok(positiveCalls.some((r) => r.rpc === "tools/call" && r.tokenLabel === "bound" && r.deckHeader === "22222222-2222-4222-8222-222222222222"), "Deck evidence shows the bound skill read for the worker deck");
    assert.ok(positiveCalls.every((r) => r.tokenLabel === "bound"), "every positive Deck record presented the bound grant");

    // Negative A: worker-deck grant removed -> admission refused, nothing
    // stored, and Deck saw no further records.
    assert.equal(evidence.negativePolicy.submitted, false);
    assert.equal(evidence.negativePolicy.code, "worker_deck_not_approved");
    assert.equal(evidence.negativePolicy.recordsAfter, evidence.positive.recordsAfter, "no Deck read attempted after grant removal");

    // Negative B: standing Deck key removed -> bearer-free claim, Deck
    // refuses, job fails before the runtime spawns, no skill content.
    assert.equal(evidence.negativeKey.removeStatus, 0);
    assert.equal(evidence.negativeKey.status, "failed");
    assert.equal(evidence.negativeKey.failureCode, "deck_bind_failed");
    assert.match(evidence.negativeKey.failureReason ?? "", /GRANT_REQUIRED/);
    assert.equal(evidence.negativeKey.resultExists, false, "no runtime result (and no skill text) without the Deck grant");
    assert.equal(evidence.negativeKey.skillText, null);
    assert.ok(!JSON.stringify(evidence.negativeKey).includes(sentinel), "negative evidence carries no skill content");
    assert.ok(evidence.negativeKey.newRecords.every((r) => r.tokenLabel === "none"), "negative Deck records were bearer-free");
    assert.ok(!evidence.negativeKey.newRecords.some((r) => r.rpc === "tools/call"), "no skill read attempted without the Deck grant");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("packed payload ships the public Deck binding modules and no private module paths", { timeout: 60_000 }, () => {
  const cacheDir = tempDir("agent-runner-public-deck-cache-");
  try {
    const out = spawnSync("npm", ["pack", "--dry-run", "--json"], {
      cwd: root, encoding: "utf8", env: npmEnv(cacheDir), timeout: 30_000,
    });
    assert.equal(out.status, 0, out.stderr);
    const [pack] = JSON.parse(out.stdout);
    const files = pack.files.map((file) => file.path.replace(/^package\//, ""));
    for (const required of ["src/deck-mcp.js", "src/deck-keys.js"]) {
      assert.ok(files.includes(required), `pack missing public Deck module ${required}`);
    }
    for (const file of files) {
      assert.ok(!file.startsWith("private/"), `pack must not ship private path ${file}`);
      assert.ok(file.split("/").at(-1) !== "mcp-endpoint.js", `pack must not ship private mcp-endpoint copy ${file}`);
      assert.ok(file.split("/").at(-1) !== "standing-keys.js", `pack must not ship private standing-keys copy ${file}`);
    }
    // Owner-data scan over the promoted modules as packed from the tree:
    // no home paths, device names, or credential-shaped literals.
    for (const file of ["src/deck-mcp.js", "src/deck-keys.js"]) {
      const source = readFileSync(join(root, file), "utf8");
      assert.ok(!/\/Users\//.test(source), `${file} carries a home path`);
      assert.ok(!/macbook-pro/i.test(source), `${file} carries a device name`);
      assert.ok(!/\badg_[A-Za-z0-9_-]{8,}/.test(source.replace("adg_...", "")), `${file} carries a credential-shaped literal`);
      for (const leaked of readdirSync(root)) assert.ok(leaked.length > 0);
    }
  } finally {
    rmSync(cacheDir, { recursive: true, force: true });
  }
});
