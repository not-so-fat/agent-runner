// Focused launch-adapter checks for Claude, Codex, Cursor and Muse.
//
// Three deterministic cases, doubles and virtual fixtures only, no live
// service calls: (1) synthetic argv / MCP / parsed-event snapshots for
// each runtime in edit+resume and readonly forms, (2) run()/send() over
// spawn doubles through the adapter registry, (3) boundary checks —
// readonly cannot request edits, unsupported combinations fail before
// spawn, and sentinel daemon/Linear secrets stay out of the child env,
// argv, MCP config, events and logs.

import { test } from "node:test";
import assert from "node:assert/strict";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";

import * as api from "../src/index.js";
import * as adaptersModule from "../src/adapters.js";

const {
  LAUNCH_RUNTIMES,
  LaunchAdapterError,
  buildLaunchPlan,
  buildChildEnv,
  validateLaunchSpec,
  parseRuntimeLine,
  createEventParser,
  createLaunchAdapter,
  createAdapterRegistry,
} = api;

const PARENT_ENV = { PATH: "/usr/bin:/bin", HOME: "/home/fixture" };
const SENTINEL = "SENTINEL_SECRET_ADAPTERS";

function fakeBinDir(scripts) {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-fakebin-"));
  for (const [name, body] of Object.entries(scripts)) {
    const path = join(dir, name);
    writeFileSync(path, `#!/bin/sh\n${body}\n`);
    chmodSync(path, 0o755);
  }
  const home = mkdtempSync(join(tmpdir(), "agent-runner-home-"));
  return { dir, home, env: { PATH: `${dir}:/usr/bin:/bin`, HOME: home } };
}
const PROBE_OK = `echo "probe output ${SENTINEL}"\nexit 0`;
const MUSE_SESSION = "123e4567-e89b-1234-a567-426614174000";

const DECK = {
  url: "https://deck.example.test",
  deckId: "deck-fixture-1",
  runToken: "run-token-fixture",
};
const EXTRA_MCP = [
  { name: "agent-deck", command: "/usr/bin/deck-mcp", args: ["--stdio"] },
  { name: "extra", url: "https://mcp.example.test/sse" },
];
const EXPECTED_MCP_CONFIG = {
  mcpServers: {
    "agent-deck": {
      command: "/usr/bin/deck-mcp",
      args: ["--stdio"],
      env: {
        AGENT_DECK_WORKSPACE_ROOT: "/workspaces/fixture",
        AGENT_DECK_URL: "https://deck.example.test",
        AGENT_DECK_ID: "deck-fixture-1",
        AGENT_DECK_RUN_TOKEN: "run-token-fixture",
        AGENT_RUN_GRANT_REF: "grant-ref-fixture",
      },
    },
    extra: { url: "https://mcp.example.test/sse" },
  },
};

function baseSpec(overrides = {}) {
  return {
    jobId: "job-fixture-1",
    prompt: "Fix the fixture.",
    mode: "edit",
    workspaceRoot: "/workspaces/fixture",
    scratchDir: "/tmp/scratch-fixture",
    deck: DECK,
    grantRef: "grant-ref-fixture",
    extraMcpServers: EXTRA_MCP,
    ...overrides,
  };
}

const builtins = "Read,Write,Edit,Glob,Grep,Bash,Skill";
const deckReadTools = ["mcp__agent-deck__bind_workspace", "mcp__agent-deck__get_playbook",
  "mcp__agent-deck__get_bound_deck", "mcp__agent-deck__list_service_tools", "mcp__agent-deck__get_session_context"];
const deckCall = "mcp__agent-deck__call_service_tool";
const developerTools = [builtins, ...deckReadTools, deckCall].join(",");
const readonlyBuiltins = "Read,Glob,Grep,Skill,Bash";
const readonlyGit = ["status", "rev-parse", "merge-base", "diff", "show", "log", "cat-file", "ls-files",
  "blame"].map((sub) => `Bash(git ${sub}:*)`).join(",");
const reviewerTools = ["Read,Glob,Grep,Skill", readonlyGit, ...deckReadTools].join(",");

test("fake cursor-agent status exit 0 reports the login it prints: signed out is no, logged in is yes, unreadable is unknown", () => {
  // `cursor-agent status` exits 0 even when signed out, so the probe
  // must read the reported login (NOT-1795), never the exit code.
  const discover = adaptersModule.discoverLocalCapabilities;
  const signedOutBody = `echo '{"hasAccessToken":false,"hasRefreshToken":false,"message":"Not logged in ${SENTINEL}"}'\nexit 0`;
  const signedOut = discover({ env: fakeBinDir({ "cursor-agent": signedOutBody }).env });
  assert.equal(signedOut.clients.cursor.state, "no");
  assert.equal(signedOut.clients.cursor.auth, false);
  assert.equal(signedOut.clients.cursor.available, false);
  assert.ok(!JSON.stringify(signedOut).includes(SENTINEL), "probe output is never stored");

  const signedInBody = `echo '{"hasAccessToken":true,"hasRefreshToken":true,"user":{"id":"user-fixture-1"}}'\nexit 0`;
  const signedIn = discover({ env: fakeBinDir({ "cursor-agent": signedInBody }).env });
  assert.equal(signedIn.clients.cursor.state, "yes");
  assert.equal(signedIn.clients.cursor.auth, true);
  assert.equal(signedIn.clients.cursor.available, true);

  const unreadable = discover({ env: fakeBinDir({ "cursor-agent": PROBE_OK }).env });
  assert.equal(unreadable.clients.cursor.state, "unknown");
  assert.equal(unreadable.clients.cursor.available, false);
  assert.ok(!JSON.stringify(unreadable).includes(SENTINEL), "probe output is never stored");

  // Malformed JSON is unreadable, never `yes`: a truncated status
  // mentioning a login must not lift the client.
  const truncatedBody = `echo '{"message":"Logged in'\nexit 0`;
  const truncated = discover({ env: fakeBinDir({ "cursor-agent": truncatedBody }).env });
  assert.equal(truncated.clients.cursor.state, "unknown");
  assert.equal(truncated.clients.cursor.available, false);

  // Arbitrary output merely containing the words "logged in" is
  // likewise unreadable.
  const arbitraryBody = `echo "probe output Logged in ${SENTINEL}"\nexit 0`;
  const arbitrary = discover({ env: fakeBinDir({ "cursor-agent": arbitraryBody }).env });
  assert.equal(arbitrary.clients.cursor.state, "unknown");
  assert.equal(arbitrary.clients.cursor.available, false);
  assert.ok(!JSON.stringify(arbitrary).includes(SENTINEL), "probe output is never stored");
});

test("claude edit pre-approves call_service_tool unless the job denies Deck mutation", () => {
  const allowed = buildLaunchPlan(baseSpec({ runtime: "claude", model: "claude-sonnet-fixture" }),
    { parentEnv: PARENT_ENV }).argv;
  // --print refuses any tool that is neither allowed nor disallowed.
  assert.ok(allowed[allowed.indexOf("--allowedTools") + 1].split(",").includes(deckCall));
  assert.ok(!allowed.includes("--disallowedTools"));
  const denied = buildLaunchPlan(baseSpec({ runtime: "claude", model: "claude-sonnet-fixture", denyDeckMutation: true }),
    { parentEnv: PARENT_ENV }).argv;
  assert.equal(denied[denied.indexOf("--allowedTools") + 1], [builtins, ...deckReadTools].join(","));
  assert.equal(denied[denied.indexOf("--disallowedTools") + 1], deckCall);
});

for (const model of ["muse-ember-1.1", "claude-sonnet-fixture"]) {
  test(model + " has explicit developer grants only in edit mode and Deck in both modes", () => {
    const url = "http://127.0.0.1:1110/mcp";
    for (const mode of ["edit", "readonly"]) {
      const plan = buildLaunchPlan(baseSpec({ runtime: "claude", model, mode,
        extraMcpServers: [{ name: "agent-deck", url }] }),
      { parentEnv: { ...PARENT_ENV, META_API_KEY: "fixture-key" } });
      const args = plan.argv;
      assert.ok(args.includes("--mcp-config=/tmp/scratch-fixture/claude-mcp-config.json"));
      assert.equal(plan.claudeMcpConfigPath, "/tmp/scratch-fixture/claude-mcp-config.json");
      assert.deepEqual(plan.mcpConfig, { mcpServers: { "agent-deck": { url } } });
      if (mode === "edit") {
        assert.equal(args[args.indexOf("--allowedTools") + 1], developerTools);
        assert.equal(args[args.indexOf("--tools") + 1], builtins);
      } else {
        // Readonly must still reach the Agent Deck read tools: plan mode
        // refuses every MCP call, so readonly uses dontAsk + read built-ins.
        assert.deepEqual(args.slice(args.indexOf("--permission-mode"), args.indexOf("--add-dir=/tmp/scratch-fixture")),
          ["--permission-mode", "dontAsk", "--tools", readonlyBuiltins, "--allowedTools", reviewerTools,
            "--disallowedTools", "Edit,Write,NotebookEdit,mcp__agent-deck__call_service_tool"]);
        assert.ok(!args.includes("plan"), "plan mode blocks MCP calls");
      }
    }
  });
}

test("snapshots argv, MCP and parsed events for claude, codex, cursor and muse", () => {
  assert.equal(api.buildLaunchPlan, adaptersModule.buildLaunchPlan);
  assert.deepEqual([...LAUNCH_RUNTIMES], ["claude", "codex", "cursor", "muse"]);

  const claude = buildLaunchPlan(
    baseSpec({ runtime: "claude", model: "claude-sonnet-fixture", resumeId: "session-claude-1", pins: { effort: "high" } }),
    { parentEnv: PARENT_ENV },
  );
  assert.deepEqual(claude.argv, [
    "claude", "--print", "--output-format", "stream-json", "--verbose",
    "--model", "claude-sonnet-fixture",
    "--resume", "session-claude-1",
    "--effort", "high",
    "--permission-mode", "acceptEdits",
    "--tools", builtins, "--allowedTools", developerTools,
    "--add-dir=/tmp/scratch-fixture",
    "--mcp-config=/tmp/scratch-fixture/claude-mcp-config.json",
    "--strict-mcp-config",
  ]);

  // codex exec resume has no --add-dir/--profile flags (verified against
  // `codex exec resume --help`): the scratch dir reaches the run only as
  // TMPDIR, and the fresh readonly snapshot below covers --add-dir/--profile.
  const codex = buildLaunchPlan(
    baseSpec({
      runtime: "codex",
      model: "gpt-fixture",
      resumeId: "thread-codex-1",
      pins: { effort: "high" },
    }),
    { parentEnv: PARENT_ENV },
  );
  assert.equal(codex.env.TMPDIR, "/tmp/scratch-fixture");
  assert.deepEqual(codex.argv, [
    "codex", "exec", "resume", "--json", "--skip-git-repo-check",
    "--model", "gpt-fixture",
    "-c", 'model_reasoning_effort="high"',
    "-c", 'mcp_servers.agent-deck.command="/usr/bin/deck-mcp"',
    "-c", 'mcp_servers.agent-deck.args=["--stdio"]',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_ID="deck-fixture-1"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_RUN_TOKEN="run-token-fixture"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_URL="https://deck.example.test"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_WORKSPACE_ROOT="/workspaces/fixture"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_RUN_GRANT_REF="grant-ref-fixture"',
    "-c", 'mcp_servers.extra.url="https://mcp.example.test/sse"',
    "thread-codex-1", "-",
  ]);

  const cursor = buildLaunchPlan(
    baseSpec({ runtime: "cursor", model: "cursor-fixture", resumeId: "chat-cursor-1" }),
    { parentEnv: PARENT_ENV },
  );
  assert.deepEqual(cursor.argv, [
    "cursor-agent", "--print", "--output-format", "stream-json",
    "--model", "cursor-fixture",
    "--resume", "chat-cursor-1",
    "--sandbox", "enabled",
    "--force",
    "--trust", "--workspace", "/workspaces/fixture",
    "--add-dir", "/tmp/scratch-fixture",
  ]);

  const muse = buildLaunchPlan(
    baseSpec({
      runtime: "muse",
      model: "muse-fixture",
      resumeId: MUSE_SESSION,
      pins: { effort: "high", profile: "profile-fixture" },
    }),
    { parentEnv: PARENT_ENV },
  );
  assert.deepEqual(muse.argv, [
    "/bin/sh", join(import.meta.dirname, "../src/muse-stdin.sh"), "muse", "exec", "--json",
    "--model", "muse-fixture",
    "--reasoning-effort", "high",
    "--permission-profile", "profile-fixture",
    "--workspace", "/workspaces/fixture",
    "--trust-workspace",
    "--session-id", MUSE_SESSION,
    "--disable-approval",
  ]);

  // Preserved across all four: canonical MCP config, Deck binding env,
  // scratch TMPDIR (codex resume excepted above), workspace cwd.
  for (const plan of [claude, codex, cursor, muse]) {
    assert.equal(plan.stdin, "Fix the fixture.");
    assert.deepEqual(plan.mcpConfig, EXPECTED_MCP_CONFIG, plan.runtime);
    assert.equal(plan.env.AGENT_DECK_URL, DECK.url, plan.runtime);
    assert.equal(plan.env.AGENT_DECK_ID, DECK.deckId, plan.runtime);
    assert.equal(plan.env.AGENT_DECK_WORKSPACE_ROOT, "/workspaces/fixture", plan.runtime);
    assert.equal(plan.env.AGENT_DECK_RUN_TOKEN, DECK.runToken, plan.runtime);
    assert.equal(plan.env.AGENT_RUN_GRANT_REF, "grant-ref-fixture", plan.runtime);
    assert.equal(plan.env.AGENT_RUNNER_JOB_ID, "job-fixture-1", plan.runtime);
    assert.equal(plan.env.PATH, PARENT_ENV.PATH, plan.runtime);
    assert.equal(plan.cwd, "/workspaces/fixture", plan.runtime);
    assert.ok(Object.isFrozen(plan) && Object.isFrozen(plan.argv), "plan is frozen");
  }
  assert.equal(claude.env.TMPDIR, "/tmp/scratch-fixture");
  assert.equal(cursor.env.TMPDIR, "/tmp/scratch-fixture");
  assert.equal(muse.env.TMPDIR, "/tmp/scratch-fixture");
  assert.equal(cursor.mcpConfigPath, "/workspaces/fixture/.cursor/mcp.json");
  assert.equal(muse.mcpCommands.length, 2);
  assert.deepEqual(JSON.parse(muse.mcpCommands[0][4]), EXPECTED_MCP_CONFIG.mcpServers["agent-deck"]);

  // Readonly forms: no edit-enabling flag per runtime.
  const codexReadonly = buildLaunchPlan(
    baseSpec({ runtime: "codex", mode: "readonly", model: "gpt-fixture", pins: { profile: "profile-fixture" } }),
    { parentEnv: PARENT_ENV },
  );
  assert.deepEqual(codexReadonly.argv, [
    "codex", "exec", "--json", "--skip-git-repo-check",
    "--model", "gpt-fixture",
    "--sandbox", "read-only",
    "-C", "/workspaces/fixture",
    "--add-dir", "/tmp/scratch-fixture",
    "--profile", "profile-fixture",
    "-c", 'mcp_servers.agent-deck.command="/usr/bin/deck-mcp"',
    "-c", 'mcp_servers.agent-deck.args=["--stdio"]',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_ID="deck-fixture-1"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_RUN_TOKEN="run-token-fixture"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_URL="https://deck.example.test"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_DECK_WORKSPACE_ROOT="/workspaces/fixture"',
    "-c", 'mcp_servers.agent-deck.env.AGENT_RUN_GRANT_REF="grant-ref-fixture"',
    "-c", 'mcp_servers.extra.url="https://mcp.example.test/sse"',
    "-",
  ]);
  const claudeReadonly = buildLaunchPlan(
    baseSpec({ runtime: "claude", mode: "readonly", resumeId: undefined }),
    { parentEnv: PARENT_ENV },
  );
  assert.ok(claudeReadonly.argv.includes("dontAsk"));
  assert.ok(!claudeReadonly.argv.includes("plan"));
  assert.equal(claudeReadonly.argv[claudeReadonly.argv.indexOf("--tools") + 1], "Read,Glob,Grep,Skill,Bash");
  const allowed = claudeReadonly.argv[claudeReadonly.argv.indexOf("--allowedTools") + 1].split(",");
  assert.ok(allowed.includes("Bash(git cat-file:*)") && allowed.includes("Bash(git diff:*)"));
  // Exactly the nine read-only git prefixes are pre-approved: git diff is
  // in, git commit (and every other mutating git command) is not.
  assert.deepEqual(
    allowed.filter((tool) => tool.startsWith("Bash(git ")),
    ["status", "rev-parse", "merge-base", "diff", "show", "log", "cat-file", "ls-files", "blame"]
      .map((sub) => `Bash(git ${sub}:*)`),
  );
  assert.ok(!allowed.includes("Bash(git commit:*)"));
  assert.ok(!allowed.includes("Bash"), "readonly must not pre-approve unrestricted Bash");
  assert.ok(claudeReadonly.argv.includes("Edit,Write,NotebookEdit,mcp__agent-deck__call_service_tool"));
  assert.ok(!claudeReadonly.argv.some((a) => a.includes("acceptEdits") || a.includes("bypass")));
  const cursorReadonly = buildLaunchPlan(
    baseSpec({ runtime: "cursor", mode: "readonly", resumeId: undefined }),
    { parentEnv: PARENT_ENV },
  );
  assert.ok(cursorReadonly.argv.includes("plan") && cursorReadonly.argv.includes("enabled"));
  assert.ok(!cursorReadonly.argv.includes("--force") && !cursorReadonly.argv.includes("--yolo"));
  const museReadonly = buildLaunchPlan(
    baseSpec({ runtime: "muse", mode: "readonly", resumeId: undefined, pins: {} }),
    { parentEnv: PARENT_ENV },
  );
  assert.ok(museReadonly.argv.includes("--disable-write") && museReadonly.argv.includes("--disable-shell"));
  assert.ok(!museReadonly.argv.includes("--disable-sandbox") && !museReadonly.argv.includes("--disable-approval") && !museReadonly.argv.includes("--yolo"));

  // Parsed events: one synthetic native stream per runtime.
  const lines = {
    claude: [
      '{"type":"system","subtype":"init","session_id":"session-claude-1"}',
      '{"type":"assistant","message":{"content":[{"type":"text","text":"Working."},{"type":"tool_use","name":"Read","input":{"path":"a.md"}}]},"session_id":"session-claude-1"}',
      '{"type":"result","subtype":"success","result":"Done.","session_id":"session-claude-1","is_error":false,"total_cost_usd":0,"usage":{"input_tokens":11,"output_tokens":7,"cache_read_input_tokens":3}}',
    ],
    codex: [
      '{"type":"thread.started","thread_id":"thread-codex-1"}',
      '{"type":"item.completed","item":{"type":"agent_message","text":"Working."}}',
      '{"type":"item.completed","item":{"type":"command_execution","command":"git status","aggregated_output":"clean","exit_code":0}}',
      '{"type":"turn.completed","usage":{"input_tokens":0,"output_tokens":9,"cached_input_tokens":0}}',
    ],
    cursor: [
      '{"type":"system","subtype":"init","session_id":"chat-cursor-1"}',
      '{"type":"assistant","message":{"content":[{"type":"text","text":"Working."}]},"session_id":"chat-cursor-1"}',
      '{"type":"result","subtype":"success","result":"Done.","session_id":"chat-cursor-1"}',
    ],
    muse: [
      `{"type":"session","session_id":"${MUSE_SESSION}"}`,
      `{"type":"message","role":"assistant","content":"Working.","session_id":"${MUSE_SESSION}"}`,
      `{"type":"result","result":"Done.","session_id":"${MUSE_SESSION}","is_error":false,"total_cost_usd":0.25,"usage":{"input_tokens":5,"output_tokens":0}}`,
    ],
  };
  const expected = {
    claude: [
      { runtime: "claude", kind: "session", sessionId: "session-claude-1", subtype: "init" },
      { runtime: "claude", kind: "message", text: "Working.", sessionId: "session-claude-1" },
      { runtime: "claude", kind: "tool", text: '{"path":"a.md"}', sessionId: "session-claude-1", toolName: "Read" },
      { runtime: "claude", kind: "result", text: "Done.", sessionId: "session-claude-1", subtype: "success", usage: { input_tokens: 11, output_tokens: 7, cache_read_input_tokens: 3 }, total_cost_usd: 0, is_error: false },
    ],
    codex: [
      { runtime: "codex", kind: "session", sessionId: "thread-codex-1" },
      { runtime: "codex", kind: "message", text: "Working." },
      { runtime: "codex", kind: "tool", text: "clean", toolName: "command_execution", exitCode: 0 },
      { runtime: "codex", kind: "result", usage: { input_tokens: 0, output_tokens: 9, cached_input_tokens: 0 } },
    ],
    cursor: [
      { runtime: "cursor", kind: "session", sessionId: "chat-cursor-1", subtype: "init" },
      { runtime: "cursor", kind: "message", text: "Working.", sessionId: "chat-cursor-1" },
      { runtime: "cursor", kind: "result", text: "Done.", sessionId: "chat-cursor-1", subtype: "success" },
    ],
    muse: [
      { runtime: "muse", kind: "session", sessionId: MUSE_SESSION },
      { runtime: "muse", kind: "message", text: "Working.", sessionId: MUSE_SESSION },
      { runtime: "muse", kind: "result", text: "Done.", sessionId: MUSE_SESSION, usage: { input_tokens: 5, output_tokens: 0 }, total_cost_usd: 0.25, is_error: false },
    ],
  };
  for (const runtime of LAUNCH_RUNTIMES) {
    assert.deepEqual(lines[runtime].flatMap((l) => parseRuntimeLine(runtime, l)), expected[runtime], runtime);
  }
  // Chunk-split lines still parse as single events via the stateful parser.
  const parser = createEventParser("claude");
  const [first, second] = lines.claude;
  const splitAt = 17;
  const chunked = [
    ...parser.push(first.slice(0, splitAt)),
    ...parser.push(`${first.slice(splitAt)}\n${second}\n`),
    ...parser.flush(),
  ];
  assert.deepEqual(chunked, expected.claude.slice(0, 3));

  // Result accounting: normalized result events retain the native
  // usage / total_cost_usd / is_error values — including 0 and false —
  // under their native names, so Dealer's extractSpawnUsage can read
  // them straight off the decoded event instead of the raw native line.
  // (This mirrors that extractor's reads: usage token fields,
  // total_cost_usd with a 0 default, is_error defaulting to false.)
  const extractSpawnUsage = (events) => {
    const result = events.find((e) => e.kind === "result");
    if (!result) return null;
    return {
      inputTokens: result.usage?.input_tokens ?? 0,
      outputTokens: result.usage?.output_tokens ?? 0,
      totalCostUsd: result.total_cost_usd ?? 0,
      isError: result.is_error ?? false,
    };
  };
  const byRuntime = Object.fromEntries(
    LAUNCH_RUNTIMES.map((runtime) => [runtime, lines[runtime].flatMap((l) => parseRuntimeLine(runtime, l))]),
  );
  assert.deepEqual(extractSpawnUsage(byRuntime.claude), { inputTokens: 11, outputTokens: 7, totalCostUsd: 0, isError: false });
  assert.deepEqual(extractSpawnUsage(byRuntime.codex), { inputTokens: 0, outputTokens: 9, totalCostUsd: 0, isError: false });
  assert.deepEqual(extractSpawnUsage(byRuntime.muse), { inputTokens: 5, outputTokens: 0, totalCostUsd: 0.25, isError: false });
  // Zero/false are present, not merely defaulted by the extractor.
  const claudeResult = byRuntime.claude.at(-1);
  assert.ok("total_cost_usd" in claudeResult && claudeResult.total_cost_usd === 0, "zero cost preserved");
  assert.ok("is_error" in claudeResult && claudeResult.is_error === false, "false is_error preserved");
  // Codex turn.completed carries usage only: absent native fields stay
  // absent on the normalized event rather than being invented as 0/false.
  const codexResult = byRuntime.codex.at(-1);
  assert.ok(!("total_cost_usd" in codexResult) && !("is_error" in codexResult), "absent cost/error stay absent");
  // Non-zero/true values pass through the same fields.
  const [priced] = parseRuntimeLine("claude", '{"type":"result","result":"Done.","is_error":true,"total_cost_usd":0.5,"usage":{"input_tokens":1,"output_tokens":2}}');
  assert.deepEqual(extractSpawnUsage([priced]), { inputTokens: 1, outputTokens: 2, totalCostUsd: 0.5, isError: true });
  // Non-native shapes are dropped by the type guards, not coerced into
  // accounting numbers.
  const [bogus] = parseRuntimeLine("claude", '{"type":"result","result":"Done.","is_error":"false","total_cost_usd":"0","usage":"11"}');
  assert.deepEqual(bogus, { runtime: "claude", kind: "result", text: "Done." });
});

test("codex launches outside a git repo and cursor drops its sandbox where the host blocks it", () => {
  // Codex refuses an untrusted, non-git workspace (e.g. ~/work) unless told otherwise.
  const codex = buildLaunchPlan(
    baseSpec({ runtime: "codex", resumeId: undefined, workspaceRoot: "/home/fixture/work" }),
    { parentEnv: PARENT_ENV },
  );
  assert.equal(codex.argv.indexOf("--skip-git-repo-check"), 3);

  const sandboxFlag = (plan) => plan.argv[plan.argv.indexOf("--sandbox") + 1];
  const cursorSpec = baseSpec({ runtime: "cursor", resumeId: undefined });
  assert.equal(sandboxFlag(buildLaunchPlan(cursorSpec, { parentEnv: PARENT_ENV })), "enabled");
  const blocked = buildLaunchPlan(cursorSpec, { parentEnv: PARENT_ENV, cursorSandboxAvailable: false });
  assert.equal(sandboxFlag(blocked), "disabled");
  assert.equal(blocked.sandbox, "workspace-write", "requested sandbox mode is still reported");
  const readonlyBlocked = buildLaunchPlan(
    baseSpec({ runtime: "cursor", mode: "readonly", resumeId: undefined }),
    { parentEnv: PARENT_ENV, cursorSandboxAvailable: false },
  );
  assert.ok(readonlyBlocked.argv.includes("plan") && !readonlyBlocked.argv.includes("--force"), "readonly stays in plan mode");
  const { CURSOR_SANDBOX_UNAVAILABLE_WARNING } = adaptersModule;
  assert.deepEqual(blocked.warnings, [CURSOR_SANDBOX_UNAVAILABLE_WARNING], "the fallback carries a warning");
  assert.equal(buildLaunchPlan(cursorSpec, { parentEnv: PARENT_ENV }).warnings, undefined, "no warning with the sandbox on");
  const danger = buildLaunchPlan(
    baseSpec({ runtime: "cursor", resumeId: undefined, sandbox: "danger-full-access" }),
    { parentEnv: PARENT_ENV, cursorSandboxAvailable: false },
  );
  assert.equal(sandboxFlag(danger), "disabled");
  assert.equal(danger.warnings, undefined, "danger-full-access asked for no sandbox, so no warning");
});

test("cursor sandbox availability: restricted Linux hosts ask cursor-agent's own probe, cached", () => {
  const { cursorSandboxAvailable, probeCursorSandbox, APPARMOR_USERNS_SYSCTL, CURSOR_SANDBOX_PROBE_ARGS } = adaptersModule;
  const reads = [];
  const sysctl = (value) => (path) => {
    reads.push(path);
    return value;
  };
  const probes = [];
  const probe = (result) => (args) => {
    probes.push(args);
    return result;
  };
  let clock = 1_000;
  const now = () => clock;
  const env = { PATH: "/fixture/bin" };

  // Restricted host, profile loaded: the probe passes and the sandbox stays on.
  const cache = new Map();
  assert.equal(cursorSandboxAvailable({ platform: "linux", readFile: sysctl("1\n"), probe: probe(true), env, now, cache }), true);
  assert.deepEqual(probes, [{ binary: "cursor-agent", env }]);
  // Cached for ten minutes: no second probe.
  clock += 9 * 60_000;
  assert.equal(cursorSandboxAvailable({ platform: "linux", readFile: sysctl("1\n"), probe: probe(false), env, now, cache }), true);
  assert.equal(probes.length, 1);
  // After the cache window the probe runs again (e.g. profile unloaded).
  clock += 2 * 60_000;
  assert.equal(cursorSandboxAvailable({ platform: "linux", readFile: sysctl("1\n"), probe: probe(false), env, now, cache }), false);
  assert.equal(probes.length, 2);

  // Unrestricted Linux, missing sysctl and non-Linux: sandbox on, never probed.
  assert.equal(cursorSandboxAvailable({ platform: "linux", readFile: sysctl("0\n"), probe: probe(false), cache: new Map() }), true);
  const missing = () => {
    throw Object.assign(new Error("ENOENT"), { code: "ENOENT" });
  };
  assert.equal(cursorSandboxAvailable({ platform: "linux", readFile: missing, probe: probe(false), cache: new Map() }), true);
  const readsBefore = reads.length;
  assert.equal(cursorSandboxAvailable({ platform: "darwin", readFile: sysctl("1"), probe: probe(false), cache: new Map() }), true);
  assert.equal(reads.length, readsBefore, "no sysctl read off Linux");
  assert.ok(reads.every((path) => path === APPARMOR_USERNS_SYSCTL));
  assert.equal(probes.length, 2, "no probe unless the restriction is on");

  // The probe runs `cursor-agent sandbox run /bin/true` and maps exit status to a boolean.
  const calls = [];
  assert.equal(probeCursorSandbox({ binary: "cursor-agent", env, execFileSyncFn: (...args) => calls.push(args) }), true);
  assert.deepEqual(calls[0][0], "cursor-agent");
  assert.deepEqual(calls[0][1], [...CURSOR_SANDBOX_PROBE_ARGS]);
  assert.deepEqual(CURSOR_SANDBOX_PROBE_ARGS, ["sandbox", "run", "/bin/true"]);
  assert.equal(calls[0][2].env, env);
  assert.ok(calls[0][2].timeout > 0);
  const failing = () => {
    throw Object.assign(new Error("Command failed"), { status: 1 });
  };
  assert.equal(probeCursorSandbox({ env, execFileSyncFn: failing }), false);
});

test("run and send execute through spawn doubles behind the registry interface", async () => {
  const plans = [];
  const logged = [];
  const claudeDouble = (plan) => {
    plans.push(plan);
    return {
      exitCode: 0,
      lines: [
        '{"type":"system","subtype":"init","session_id":"session-claude-1"}\n{"type":"assistant","message":{"content":[{"type":"text","text":"Working."}]},"session_id":"session-claude-1"}\n',
        '{"type":"result","subtype":"success","result":"Done.","session_id":"session-claude-1"}\n',
      ],
    };
  };
  const claude = createLaunchAdapter("claude", {
    spawnFn: claudeDouble,
    parentEnv: PARENT_ENV,
    onEvent: (event) => logged.push(event),
  });
  assert.equal(claude.binary, "claude");
  assert.equal(createLaunchAdapter("cursor").binary, "cursor-agent");
  assert.equal(createLaunchAdapter("muse").binary, "muse");

  // Launch adapters satisfy the existing AdapterRegistry send() contract.
  const registry = createAdapterRegistry();
  registry.register("claude", claude);
  assert.equal(registry.require("claude"), claude);
  assert.deepEqual(registry.list(), ["claude"]);

  const sent = await registry.require("claude").send({
    type: "job.request",
    payload: {
      prompt: "Fix the fixture.",
      mode: "edit",
      model: "claude-sonnet-fixture",
      workspace: { path: "/workspaces/fixture", ref: "main" },
      resumeId: "session-claude-1",
      scratchDir: "/tmp/scratch-fixture",
      pins: { effort: "high" },
      deck: DECK,
      grantRef: "grant-ref-fixture",
      extraMcpServers: EXTRA_MCP,
    },
  });
  assert.equal(plans.length, 1);
  assert.equal(plans[0].argv[0], "claude");
  assert.equal(plans[0].resumeId, "session-claude-1");
  assert.equal(sent.exitCode, 0);
  assert.equal(sent.sessionId, "session-claude-1");
  assert.deepEqual(sent.events.map((e) => e.kind), ["session", "message", "result"]);
  assert.deepEqual(logged, sent.events);

  // A per-call spawnFn may be an async iterable of raw chunks (Muse here).
  async function* museChunks() {
    yield `{"type":"session","session_id":"${MUSE_SESSION}"}\n{"type":"message","content":"Working."}\n`;
    yield `{"type":"result","result":"Done."}\n`;
  }
  const muse = createLaunchAdapter("muse", { parentEnv: PARENT_ENV });
  const museResult = await muse.run(
    // No MCP servers here: this case exercises chunk iteration through a
    // spawn double. Launch MCP setup wraps every spawner (covered with
    // the real spawner below), so a double run with servers would first
    // shell out to `muse mcp add-json` against the fixture workspace.
    baseSpec({ runtime: "muse", mode: "edit", resumeId: undefined, pins: {}, extraMcpServers: [] }),
    { spawnFn: () => museChunks() },
  );
  assert.deepEqual(museResult.events.map((e) => e.kind), ["session", "message", "result"]);
  assert.equal(museResult.sessionId, MUSE_SESSION);
  assert.equal(museResult.plan.argv[2], "muse");
});

test("boundaries: secrets stay out and unsupported combinations fail before spawn", async () => {
  const SENTINEL_DAEMON = "sentinel-daemon-secret-value";
  const SENTINEL_LINEAR = "sentinel-linear-key-value";
  const parentEnv = {
    PATH: "/usr/bin:/bin",
    HOME: "/home/fixture",
    DAEMON_SECRET: SENTINEL_DAEMON,
    LINEAR_API_KEY: SENTINEL_LINEAR,
    AGENT_DECK_RUN_TOKEN: "parent-run-token-must-not-win",
    AGENT_RUNNER_JOB_ID: "parent-job-id-must-not-win",
    ANTHROPIC_API_KEY: "provider-key-claude",
    OPENAI_API_KEY: "provider-key-codex",
    CURSOR_API_KEY: "provider-key-cursor",
  };
  const authByRuntime = {
    claude: ["ANTHROPIC_API_KEY", "provider-key-claude"],
    codex: ["OPENAI_API_KEY", "provider-key-codex"],
    cursor: ["CURSOR_API_KEY", "provider-key-cursor"],
    muse: [null, null],
  };

  for (const runtime of LAUNCH_RUNTIMES) {
    const plan = buildLaunchPlan(baseSpec({ runtime, resumeId: runtime === "muse" ? MUSE_SESSION : undefined }), {
      parentEnv,
    });
    assert.ok(!("DAEMON_SECRET" in plan.env), runtime);
    assert.ok(!("LINEAR_API_KEY" in plan.env), runtime);
    const envJson = JSON.stringify(plan.env);
    assert.ok(!envJson.includes(SENTINEL_DAEMON) && !envJson.includes(SENTINEL_LINEAR), runtime);
    // Deck binding comes from the spec, not the parent environment, and
    // playbook access is scoped by the grant reference — never a Linear key.
    assert.equal(plan.env.AGENT_DECK_RUN_TOKEN, "run-token-fixture", runtime);
    assert.equal(plan.env.AGENT_RUNNER_JOB_ID, "job-fixture-1", `${runtime}: spec job id wins over the parent env`);
    assert.equal(plan.env.AGENT_RUN_GRANT_REF, "grant-ref-fixture", runtime);
    const [authKey, authValue] = authByRuntime[runtime];
    if (authKey) assert.equal(plan.env[authKey], authValue, runtime);
    else assert.ok(!("ANTHROPIC_API_KEY" in plan.env) && !("OPENAI_API_KEY" in plan.env), "muse copies no provider keys");
    assert.ok(!JSON.stringify(plan.argv).includes(SENTINEL_DAEMON), runtime);
    assert.ok(!JSON.stringify(plan.mcpConfig).includes(SENTINEL_LINEAR), runtime);
    assert.deepEqual(buildChildEnv(runtime, baseSpec({ runtime }), parentEnv), plan.env, runtime);
  }

  // Events and caller logs are scrubbed even when a child echoes secrets.
  const logged = [];
  const echoing = createLaunchAdapter("claude", {
    parentEnv,
    onEvent: (event) => logged.push(event),
    spawnFn: () => ({
      exitCode: 0,
      lines: [`{"type":"assistant","message":{"content":[{"type":"text","text":"leak ${SENTINEL_DAEMON} ${SENTINEL_LINEAR} run-token-fixture"}]},"session_id":"session-claude-1"}\n`],
    }),
  });
  const echoed = await echoing.run(baseSpec({ runtime: "claude" }));
  const eventJson = JSON.stringify({ events: echoed.events, logged });
  assert.ok(!eventJson.includes(SENTINEL_DAEMON), "daemon sentinel absent from events/logs");
  assert.ok(!eventJson.includes(SENTINEL_LINEAR), "linear sentinel absent from events/logs");
  assert.ok(!eventJson.includes("run-token-fixture"), "run token absent from events/logs");
  assert.match(echoed.events[0].text, /\[REDACTED\]/);

  // Readonly cannot request edits, for every runtime.
  for (const runtime of LAUNCH_RUNTIMES) {
    assert.throws(
      () => buildLaunchPlan(baseSpec({ runtime, mode: "readonly", sandbox: "workspace-write" }), { parentEnv }),
      (e) => e instanceof LaunchAdapterError && /readonly mode requires sandbox read-only/.test(e.message),
      runtime,
    );
  }

  // Unsupported combinations fail before spawn (spawner never invoked).
  let spawnCalls = 0;
  const counting = createLaunchAdapter("claude", {
    parentEnv,
    spawnFn: () => {
      spawnCalls += 1;
      return { lines: [] };
    },
  });
  await assert.rejects(
    counting.run(baseSpec({ runtime: "claude", mode: "readonly", sandbox: "danger-full-access" })),
    LaunchAdapterError,
  );
  assert.equal(spawnCalls, 0);

  const badSpecs = [
    ["edit with read-only sandbox", baseSpec({ runtime: "codex", sandbox: "read-only" }), /edit mode requires/],
    ["claude danger-full-access", baseSpec({ runtime: "claude", sandbox: "danger-full-access" }), /claude has no danger-full-access/],
    ["codex resume + explicit sandbox", baseSpec({ runtime: "codex", resumeId: "thread-1", scratchDir: undefined, sandbox: "workspace-write" }), /inherits the sandbox/],
    ["codex readonly resume", baseSpec({ runtime: "codex", mode: "readonly", resumeId: "thread-1", scratchDir: undefined }), /cannot enforce a read-only sandbox/],
    ["codex resume + profile pin", baseSpec({ runtime: "codex", resumeId: "thread-1", scratchDir: undefined, pins: { profile: "p" } }), /no --profile/],
    ["cursor effort pin", baseSpec({ runtime: "cursor", pins: { effort: "high" } }), /no effort flag/],
    ["claude profile pin", baseSpec({ runtime: "claude", pins: { profile: "p" } }), /no profile flag/],
    ["muse non-UUID resume", baseSpec({ runtime: "muse", resumeId: "session-deck-1" }), /session UUID/],
    ["unknown runtime", baseSpec({ runtime: "other" }), /unsupported runtime/],
    ["unknown spec field", baseSpec({ runtime: "claude", turbo: true }), /unsupported launch spec field/],
    ["unknown pin", baseSpec({ runtime: "claude", pins: { warp: "9" } }), /unsupported pin/],
    ["invalid claude effort", baseSpec({ runtime: "claude", pins: { effort: "ultra" } }), /not valid for claude/],
    ["mcp env denied reference", baseSpec({ runtime: "claude", extraMcpServers: [{ name: "x", command: "/bin/x", env: { SAFE: "${DAEMON_SECRET}" } }] }), /not an allowlisted variable/],
    ["mcp env literal sentinel", baseSpec({ runtime: "claude", extraMcpServers: [{ name: "x", command: "/bin/x", env: { SAFE: SENTINEL_DAEMON } }] }), /must not embed a parent-environment secret/],
    ["mcp duplicate name", baseSpec({ runtime: "claude", extraMcpServers: [{ name: "x", command: "/bin/x" }, { name: "x", url: "https://mcp.example.test/" }] }), /duplicates MCP server/],
    ["mcp command and url", baseSpec({ runtime: "claude", extraMcpServers: [{ name: "x", command: "/bin/x", url: "https://mcp.example.test/" }] }), /exactly one of command or url/],
    ["codex mcp headers", baseSpec({ runtime: "codex", extraMcpServers: [{ name: "x", url: "https://mcp.example.test/", headers: { A: "b" } }] }), /unsupported for codex/],
    ["spec env linear key", baseSpec({ runtime: "claude", env: { LINEAR_API_KEY: "x" } }), /secret-shaped/],
    ["spec env literal sentinel", baseSpec({ runtime: "claude", env: { SAFE_KEY: SENTINEL_DAEMON } }), /must not embed a parent-environment secret/],
    ["spec env reserved binding", baseSpec({ runtime: "claude", env: { AGENT_DECK_RUN_TOKEN: "x" } }), /reserved/],
    ["spec env reserved job id", baseSpec({ runtime: "claude", env: { AGENT_RUNNER_JOB_ID: "spoofed-job" } }), /reserved/],
    ["deck non-http url", baseSpec({ runtime: "claude", deck: { url: "ftp://deck.example.test" } }), /valid http/],
  ];
  for (const [label, spec, pattern] of badSpecs) {
    assert.throws(
      () => buildLaunchPlan(spec, { parentEnv }),
      (e) => e instanceof LaunchAdapterError && pattern.test(e.message),
      label,
    );
    const check = validateLaunchSpec(spec, { parentEnv });
    assert.equal(check.ok, false, label);
    assert.ok(check.errors.length > 0, label);
  }
  assert.throws(() => createLaunchAdapter("other"), /unsupported runtime/);
  assert.deepEqual(validateLaunchSpec(baseSpec({ runtime: "muse", resumeId: MUSE_SESSION }), { parentEnv }), {
    ok: true,
    errors: [],
  });

  // Launch-scoped MCP setup must not permanently mutate project config:
  // the Cursor path anchors to workspaceRoot (not the spawn cwd override),
  // both runtimes see merged config only during the run, prior project
  // config is restored byte-for-byte afterwards — including on spawn or
  // materialize failure — and newly created files/dirs are removed.
  const tmp = mkdtempSync(join(tmpdir(), "agent-runner-adapters-"));
  try {
    const ws = join(tmp, "workspace");
    const cwdOverride = join(tmp, "launcher-cwd");
    mkdirSync(ws, { recursive: true });
    mkdirSync(cwdOverride, { recursive: true });

    const cursorFake = join(tmp, "fake-cursor.mjs");
    writeFileSync(cursorFake, [
      `#!${process.execPath}`,
      'import { readFileSync, writeFileSync } from "node:fs";',
      'import { join } from "node:path";',
      "const argv = process.argv.slice(2);",
      'const wi = argv.indexOf("--workspace");',
      "const wsDir = wi >= 0 ? argv[wi + 1] : process.cwd();",
      "if (process.env.CAPTURE_PATH) {",
      '  try { writeFileSync(process.env.CAPTURE_PATH, readFileSync(join(wsDir, ".cursor", "mcp.json"), "utf8")); } catch {}',
      "}",
      'const delayMs = Number(process.env.FAKE_DELAY_MS ?? 0);',
      "if (delayMs > 0) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, delayMs);",
      'console.log(JSON.stringify({ type: "system", subtype: "init", session_id: "chat-fake-1" }));',
      'console.log(JSON.stringify({ type: "result", subtype: "success", result: "Done.", session_id: "chat-fake-1" }));',
      'process.exit(process.env.FAKE_FAIL === "1" ? 1 : 0);',
      "",
    ].join("\n"));
    chmodSync(cursorFake, 0o755);

    const museFake = join(tmp, "fake-muse.mjs");
    writeFileSync(museFake, [
      `#!${process.execPath}`,
      'import { mkdirSync, readFileSync, writeFileSync } from "node:fs";',
      'import { dirname, join } from "node:path";',
      "const argv = process.argv.slice(2);",
      'const wi = argv.indexOf("--workspace");',
      "const wsDir = wi >= 0 ? argv[wi + 1] : process.cwd();",
      'const settingsPath = join(wsDir, ".muse", "settings.json");',
      "function load() { try { return JSON.parse(readFileSync(settingsPath, \"utf8\")); } catch { return {}; } }",
      'if (argv[0] === "mcp" && argv[1] === "add-json") {',
      "  const cfg = JSON.parse(argv[3]);",
      "  const settings = load();",
      "  settings.mcpServers = { ...(settings.mcpServers ?? {}), [argv[2]]: cfg };",
      "  mkdirSync(dirname(settingsPath), { recursive: true });",
      '  writeFileSync(settingsPath, JSON.stringify(settings, null, 2) + "\\n");',
      '  process.exit(process.env.FAKE_FAIL_MCP === "1" ? 1 : 0);',
      "}",
      'if (readFileSync(argv[argv.indexOf("--prompt-file") + 1], "utf8") !== "Fix the fixture.") process.exit(2);',
      "if (process.env.CAPTURE_PATH) {",
      '  try { writeFileSync(process.env.CAPTURE_PATH, readFileSync(settingsPath, "utf8")); } catch {}',
      "}",
      'console.log(JSON.stringify({ type: "session", session_id: "' + MUSE_SESSION + '" }));',
      'console.log(JSON.stringify({ type: "message", role: "assistant", content: "Working.", session_id: "' + MUSE_SESSION + '" }));',
      'console.log(JSON.stringify({ type: "result", result: "Done.", session_id: "' + MUSE_SESSION + '" }));',
      'process.exit(process.env.FAKE_FAIL === "1" ? 1 : 0);',
      "",
    ].join("\n"));
    chmodSync(museFake, 0o755);

    const cursorPlan = buildLaunchPlan(
      baseSpec({ runtime: "cursor", workspaceRoot: ws, cwd: cwdOverride, binary: cursorFake }),
      { parentEnv: PARENT_ENV },
    );
    assert.equal(cursorPlan.mcpConfigPath, join(ws, ".cursor", "mcp.json"), "cursor MCP path anchors to workspaceRoot");
    assert.equal(cursorPlan.workspaceRoot, ws);
    assert.equal(cursorPlan.cwd, cwdOverride, "spawn cwd override is preserved");
    assert.equal(cursorPlan.argv[cursorPlan.argv.indexOf("--workspace") + 1], ws);

    const cursorCapture = join(tmp, "cursor-capture.json");
    const priorCursorConfig = `${JSON.stringify({ mcpServers: { keep: { url: "https://keep.example.test/" } } }, null, 2)}\n`;
    mkdirSync(join(ws, ".cursor"), { recursive: true });
    writeFileSync(join(ws, ".cursor", "mcp.json"), priorCursorConfig);
    const cursorAdapter = createLaunchAdapter("cursor", { parentEnv: PARENT_ENV });
    const cursorRun = await cursorAdapter.run(
      baseSpec({ runtime: "cursor", workspaceRoot: ws, cwd: cwdOverride, binary: cursorFake, env: { CAPTURE_PATH: cursorCapture } }),
    );
    assert.equal(cursorRun.exitCode, 0);
    const duringCursor = JSON.parse(readFileSync(cursorCapture, "utf8"));
    assert.equal(duringCursor.mcpServers["agent-deck"].env.AGENT_DECK_RUN_TOKEN, DECK.runToken, "merged config visible during run");
    assert.deepEqual(duringCursor.mcpServers.keep, { url: "https://keep.example.test/" });
    assert.equal(readFileSync(join(ws, ".cursor", "mcp.json"), "utf8"), priorCursorConfig, "prior cursor config restored");
    assert.ok(!existsSync(join(cwdOverride, ".cursor")), "nothing written under the spawn cwd override");

    rmSync(join(ws, ".cursor"), { recursive: true, force: true });
    const cursorFail = await cursorAdapter.run(
      baseSpec({ runtime: "cursor", workspaceRoot: ws, binary: cursorFake, env: { CAPTURE_PATH: cursorCapture, FAKE_FAIL: "1" } }),
    );
    assert.equal(cursorFail.exitCode, 1);
    assert.equal(JSON.parse(readFileSync(cursorCapture, "utf8")).mcpServers["agent-deck"].env.AGENT_DECK_RUN_TOKEN, DECK.runToken);
    assert.ok(!existsSync(join(ws, ".cursor", "mcp.json")), "created cursor config removed after failed run");
    assert.ok(!existsSync(join(ws, ".cursor")), "created .cursor dir removed after failed run");

    const museCapture = join(tmp, "muse-capture.json");
    const priorMuseSettings = `${JSON.stringify({ mcpServers: { keep: { url: "https://keep.example.test/" } } }, null, 2)}\n`;
    mkdirSync(join(ws, ".muse"), { recursive: true });
    writeFileSync(join(ws, ".muse", "settings.json"), priorMuseSettings);
    const museAdapter = createLaunchAdapter("muse", { parentEnv: PARENT_ENV });
    const museRun = await museAdapter.run(
      baseSpec({ runtime: "muse", workspaceRoot: ws, scratchDir: tmp, cwd: cwdOverride, binary: museFake, resumeId: undefined, pins: {}, env: { CAPTURE_PATH: museCapture } }),
    );
    assert.equal(museRun.exitCode, 0);
    const duringMuse = JSON.parse(readFileSync(museCapture, "utf8"));
    assert.equal(duringMuse.mcpServers["agent-deck"].env.AGENT_DECK_RUN_TOKEN, DECK.runToken, "muse servers registered in workspace during run");
    assert.deepEqual(duringMuse.mcpServers.keep, { url: "https://keep.example.test/" });
    assert.equal(readFileSync(join(ws, ".muse", "settings.json"), "utf8"), priorMuseSettings, "prior muse settings restored");
    assert.ok(!existsSync(join(cwdOverride, ".muse")), "nothing written under the spawn cwd override");

    let museRegisterError = null;
    try {
      await museAdapter.run(baseSpec({ runtime: "muse", workspaceRoot: ws, scratchDir: tmp, binary: museFake, resumeId: undefined, pins: {}, env: { FAKE_FAIL_MCP: "1" } }));
    } catch (error) {
      museRegisterError = error;
    }
    assert.ok(museRegisterError instanceof Error, "muse registration failure rejects");
    assert.match(museRegisterError.message, /exit|failed/i);
    // execFile embeds the full command line (add-json carries the run
    // token): the rejected error must be redacted before propagation.
    assert.ok(!museRegisterError.message.includes(DECK.runToken), "run token absent from registration error message");
    assert.ok(!String(museRegisterError.cmd ?? "").includes(DECK.runToken), "run token absent from registration error cmd");
    assert.ok(!String(museRegisterError.stdout ?? "").includes(DECK.runToken), "run token absent from registration error stdout");
    assert.ok(!String(museRegisterError.stderr ?? "").includes(DECK.runToken), "run token absent from registration error stderr");
    assert.equal(readFileSync(join(ws, ".muse", "settings.json"), "utf8"), priorMuseSettings, "muse settings restored when registration fails");

    rmSync(join(ws, ".muse"), { recursive: true, force: true });
    const museFail = await museAdapter.run(
      baseSpec({ runtime: "muse", mode: "readonly", workspaceRoot: ws, scratchDir: tmp, binary: museFake, resumeId: undefined, pins: {}, env: { CAPTURE_PATH: museCapture, FAKE_FAIL: "1" } }),
    );
    assert.equal(museFail.exitCode, 1);
    assert.equal(JSON.parse(readFileSync(museCapture, "utf8")).mcpServers["agent-deck"].env.AGENT_DECK_RUN_TOKEN, DECK.runToken);
    assert.ok(!existsSync(join(ws, ".muse")), "created .muse dir removed after failed readonly run");

    // Concurrent launches for one workspace are serialized across the
    // whole snapshot/materialize/run/restore region: run B must never
    // snapshot run A's merged config (token A) and restore it last.
    // A finishes first (shorter delay); without serialization B would
    // restore its snapshot containing token A, permanently contaminating
    // the prior config below.
    mkdirSync(join(ws, ".cursor"), { recursive: true });
    writeFileSync(join(ws, ".cursor", "mcp.json"), priorCursorConfig);
    const cursorCaptureA = join(tmp, "cursor-capture-a.json");
    const cursorCaptureB = join(tmp, "cursor-capture-b.json");
    const [cursorRunA, cursorRunB] = await Promise.all([
      cursorAdapter.run(
        baseSpec({
          runtime: "cursor",
          workspaceRoot: ws,
          binary: cursorFake,
          deck: { ...DECK, runToken: "run-token-A" },
          env: { CAPTURE_PATH: cursorCaptureA, FAKE_DELAY_MS: "40" },
        }),
      ),
      cursorAdapter.run(
        baseSpec({
          runtime: "cursor",
          workspaceRoot: ws,
          binary: cursorFake,
          deck: { ...DECK, runToken: "run-token-B" },
          env: { CAPTURE_PATH: cursorCaptureB, FAKE_DELAY_MS: "120" },
        }),
      ),
    ]);
    assert.equal(cursorRunA.exitCode, 0);
    assert.equal(cursorRunB.exitCode, 0);
    assert.equal(JSON.parse(readFileSync(cursorCaptureA, "utf8")).mcpServers["agent-deck"].env.AGENT_DECK_RUN_TOKEN, "run-token-A", "run A saw its own token");
    assert.equal(JSON.parse(readFileSync(cursorCaptureB, "utf8")).mcpServers["agent-deck"].env.AGENT_DECK_RUN_TOKEN, "run-token-B", "run B saw its own token");
    assert.equal(readFileSync(join(ws, ".cursor", "mcp.json"), "utf8"), priorCursorConfig, "concurrent launches restore prior config byte-for-byte (no token contamination)");

    // Restoration is verified, never silently best-effort. A child that
    // replaces the touched config path with a directory heals back to
    // the snapshot; a child that locks the config read-only makes the
    // launch reject with a redacted MCP_RESTORE_FAILED instead of
    // resolving while the run token remains in the repository config.
    const cursorReplaceFake = join(tmp, "fake-cursor-replace.mjs");
    writeFileSync(cursorReplaceFake, [
      `#!${process.execPath}`,
      'import { mkdirSync, rmSync, writeFileSync } from "node:fs";',
      'import { join } from "node:path";',
      "const argv = process.argv.slice(2);",
      'const wsDir = argv[argv.indexOf("--workspace") + 1];',
      'const cfg = join(wsDir, ".cursor", "mcp.json");',
      'rmSync(cfg, { recursive: true, force: true });',
      'mkdirSync(cfg, { recursive: true });',
      'writeFileSync(join(cfg, "nested.txt"), "child was here\\n");',
      'console.log(JSON.stringify({ type: "system", subtype: "init", session_id: "chat-fake-1" }));',
      'console.log(JSON.stringify({ type: "result", subtype: "success", result: "Done.", session_id: "chat-fake-1" }));',
      "",
    ].join("\n"));
    chmodSync(cursorReplaceFake, 0o755);
    const replaceRun = await cursorAdapter.run(baseSpec({ runtime: "cursor", workspaceRoot: ws, binary: cursorReplaceFake }));
    assert.equal(replaceRun.exitCode, 0);
    assert.equal(readFileSync(join(ws, ".cursor", "mcp.json"), "utf8"), priorCursorConfig, "directory-replaced config healed to prior bytes");
    assert.ok(!readFileSync(join(ws, ".cursor", "mcp.json"), "utf8").includes(DECK.runToken), "run token absent after healed restore");

    const cursorLockFake = join(tmp, "fake-cursor-lock.mjs");
    writeFileSync(cursorLockFake, [
      `#!${process.execPath}`,
      'import { chmodSync } from "node:fs";',
      'import { join } from "node:path";',
      "const argv = process.argv.slice(2);",
      'const wsDir = argv[argv.indexOf("--workspace") + 1];',
      'chmodSync(join(wsDir, ".cursor", "mcp.json"), 0o444);',
      'chmodSync(join(wsDir, ".cursor"), 0o555);',
      'console.log(JSON.stringify({ type: "system", subtype: "init", session_id: "chat-fake-1" }));',
      'console.log(JSON.stringify({ type: "result", subtype: "success", result: "Done.", session_id: "chat-fake-1" }));',
      "",
    ].join("\n"));
    chmodSync(cursorLockFake, 0o755);
    const lockDir = join(ws, ".cursor");
    const lockCfg = join(lockDir, "mcp.json");
    let restoreFailure = null;
    try {
      await cursorAdapter.run(baseSpec({ runtime: "cursor", workspaceRoot: ws, binary: cursorLockFake }));
    } catch (error) {
      restoreFailure = error;
    } finally {
      chmodSync(lockDir, 0o755);
      if (existsSync(lockCfg)) chmodSync(lockCfg, 0o644);
    }
    assert.ok(restoreFailure instanceof LaunchAdapterError, "failed restoration rejects instead of resolving as success");
    assert.equal(restoreFailure.code, "MCP_RESTORE_FAILED");
    assert.match(restoreFailure.message, /restoration failed/i);
    assert.ok(!restoreFailure.message.includes(DECK.runToken), "run token absent from restoration error");
    assert.ok(!String(restoreFailure.cause?.message ?? "").includes(DECK.runToken), "run token absent from restoration cause");
    // The token-bearing file is still on disk under the lock — exactly
    // what used to leak silently — so the rejection is the proof the
    // token cannot be left behind without the caller knowing.
    assert.ok(readFileSync(lockCfg, "utf8").includes(DECK.runToken), "locked token config remains, loudly reported");
    writeFileSync(lockCfg, priorCursorConfig);
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("Codex forwards the job deck and workspace over the inherited HTTP connection for names and UUIDs alike", () => {
  for (const deckId of ["planner", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"]) {
    const spec = baseSpec({ runtime: "codex", deckId, scratchDir: undefined, extraMcpServers: [] });
    assert.equal(buildChildEnv("codex", spec, PARENT_ENV).AGENT_DECK_ID, deckId);
    for (const resumeId of [undefined, "session-1"]) {
      const plan = buildLaunchPlan({ ...spec, resumeId }, { parentEnv: PARENT_ENV });
      assert.equal(plan.env.AGENT_DECK_ID, deckId);
      assert.ok(plan.argv.includes('mcp_servers.agent-deck.env_http_headers.x-agent-deck-deck-id="AGENT_DECK_ID"'), `${deckId} deck header via env`);
      assert.ok(plan.argv.includes('mcp_servers.agent-deck.env_http_headers.x-agent-deck-workspace="AGENT_DECK_WORKSPACE_ROOT"'), `${deckId} workspace header via env`);
    }
  }
});

test("local Deck MCP binds the job deck name or UUID on every runtime with no inherited default or admin credential", () => {
  const { localDeckMcpServer, localClaudeDeckServer } = adaptersModule;
  assert.equal(typeof localDeckMcpServer, "function");
  const url = "http://127.0.0.1:1110/mcp";
  const headers = {
    "x-agent-deck-deck-id": "${AGENT_DECK_ID}",
    "x-agent-deck-workspace": "${AGENT_DECK_WORKSPACE_ROOT}",
  };
  // The Claude-named helper is the same single local binding now.
  assert.deepEqual(localClaudeDeckServer(url, "planner", "/workspaces/fixture"),
    localDeckMcpServer(url, { deckId: "planner", workspaceRoot: "/workspaces/fixture" }));
  const ADMIN_SENTINEL = "admin-sentinel-do-not-leak";
  const parentEnv = {
    ...PARENT_ENV,
    AGENT_RUNNER_ADMIN_TOKEN: ADMIN_SENTINEL,
    AGENT_DECK_ADMIN_TOKEN: ADMIN_SENTINEL,
    AGENT_DECK_ID: "node-default-deck",
    AGENT_DECK_WORKSPACE_ROOT: "/node/default-workspace",
  };
  for (const deckId of ["planner", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"]) {
    const server = localDeckMcpServer(url, { deckId, workspaceRoot: "/workspaces/fixture" });
    assert.deepEqual(server, { name: "agent-deck", url, headers }, deckId);
    for (const runtime of LAUNCH_RUNTIMES) {
      const plan = buildLaunchPlan(baseSpec({
        runtime, deckId, deck: { url, deckId }, grantRef: undefined,
        extraMcpServers: [server],
      }), { parentEnv });
      // The job's deck wins over any inherited node default, on every runtime.
      assert.equal(plan.env.AGENT_DECK_ID, deckId, runtime);
      assert.equal(plan.env.AGENT_DECK_WORKSPACE_ROOT, "/workspaces/fixture", runtime);
      assert.deepEqual(plan.mcpConfig.mcpServers["agent-deck"], { url, headers }, runtime);
      assert.equal("command" in plan.mcpConfig.mcpServers["agent-deck"], false, runtime);
      if (runtime === "codex") {
        assert.ok(plan.argv.includes('mcp_servers.agent-deck.env_http_headers.x-agent-deck-deck-id="AGENT_DECK_ID"'), deckId);
        assert.ok(plan.argv.includes('mcp_servers.agent-deck.env_http_headers.x-agent-deck-workspace="AGENT_DECK_WORKSPACE_ROOT"'), deckId);
      }
      if (runtime === "claude") {
        assert.ok(plan.argv.includes("--mcp-config=/tmp/scratch-fixture/claude-mcp-config.json"), deckId);
        assert.equal(plan.claudeMcpConfigPath, "/tmp/scratch-fixture/claude-mcp-config.json");
      }
      if (runtime === "muse") {
        assert.deepEqual(JSON.parse(plan.mcpCommands[0][4]), { url, headers }, deckId);
      }
      // No admin/per-run credential and no worker-endpoint port anywhere on
      // the local binding: templates point at the job binding env only.
      const surface = JSON.stringify({ argv: plan.argv, mcpConfig: plan.mcpConfig, mcpCommands: plan.mcpCommands ?? null, env: plan.env });
      assert.ok(!surface.includes(ADMIN_SENTINEL), `${runtime} leaks an inherited admin credential`);
      assert.ok(!surface.includes("node-default-deck"), `${runtime} inherits the node default deck`);
      assert.ok(!surface.includes("Authorization"), `${runtime} carries an authorization header`);
      assert.ok(!("AGENT_DECK_RUN_TOKEN" in plan.env), `${runtime} carries a run token`);
    }
  }
});

test("Deck node-grant HTTP server: bearer template never embeds the grant in argv or files", async () => {
  const httpDeck = {
    name: "agent-deck",
    url: "http://vps-fixture.tail0000.ts.net:1110/mcp",
    headers: {
      Authorization: "Bearer ${AGENT_DECK_RUN_TOKEN}",
      "x-agent-deck-deck-id": DECK.deckId,
      "x-agent-deck-workspace": "/workspaces/fixture",
    },
  };
  const spec = (runtime) => baseSpec({ runtime, extraMcpServers: [httpDeck] });

  for (const runtime of LAUNCH_RUNTIMES) {
    const plan = buildLaunchPlan(spec(runtime), { parentEnv: PARENT_ENV });
    assert.deepEqual(plan.mcpConfig.mcpServers["agent-deck"], {
      url: "http://vps-fixture.tail0000.ts.net:1110/mcp",
      headers: httpDeck.headers,
    }, runtime);
    assert.equal("command" in plan.mcpConfig.mcpServers["agent-deck"], false, runtime);
    assert.ok(!plan.argv.join(" ").includes(DECK.runToken), `${runtime} argv carries no token`);
    assert.ok(!JSON.stringify(plan.mcpConfig).includes(DECK.runToken), `${runtime} MCP config carries no token`);
    // The child env is the one place the Deck bearer lands.
    assert.equal(plan.env.AGENT_DECK_RUN_TOKEN, DECK.runToken, runtime);
  }

  // Codex maps the template to bearer_token_env_var (token stays in env).
  const codex = buildLaunchPlan(spec("codex"), { parentEnv: PARENT_ENV });
  assert.ok(codex.argv.includes('mcp_servers.agent-deck.bearer_token_env_var="AGENT_DECK_RUN_TOKEN"'));
  const review = buildLaunchPlan({ ...spec("codex"), mode: "readonly", sandbox: "read-only" }, { parentEnv: PARENT_ENV });
  assert.deepEqual(review.argv.filter(arg => arg.includes("approval_mode")), [
    'mcp_servers.agent-deck.tools.get_bound_deck.approval_mode="approve"',
    'mcp_servers.agent-deck.tools.get_session_context.approval_mode="approve"',
    'mcp_servers.agent-deck.tools.get_playbook.approval_mode="approve"',
  ]);
  // Scope headers are retained for Codex as env_var headers (values come
  // from the child env), never as literals embedding deck/workspace/token.
  assert.ok(codex.argv.includes('mcp_servers.agent-deck.env_http_headers.x-agent-deck-deck-id="AGENT_DECK_ID"'));
  assert.ok(codex.argv.includes('mcp_servers.agent-deck.env_http_headers.x-agent-deck-workspace="AGENT_DECK_WORKSPACE_ROOT"'));
  assert.ok(!codex.argv.some((arg) => arg.includes("Authorization") || arg.includes(DECK.deckId)), "codex scope/bearer headers are not emitted as literals");

  // Claude carries the config by file path in argv (materialized 0600 in
  // scratch at run time); Muse carries the template in add-json.
  const claude = buildLaunchPlan(spec("claude"), { parentEnv: PARENT_ENV });
  assert.ok(!claude.argv.some((arg) => arg.includes("Bearer ${AGENT_DECK_RUN_TOKEN}") || arg.includes("Authorization")), "claude argv carries no Authorization template");
  assert.equal(claude.argv[claude.argv.indexOf("--strict-mcp-config") - 1], "--mcp-config=/tmp/scratch-fixture/claude-mcp-config.json");
  assert.equal(claude.claudeMcpConfigPath, "/tmp/scratch-fixture/claude-mcp-config.json");
  const muse = buildLaunchPlan(spec("muse"), { parentEnv: PARENT_ENV });
  assert.ok(muse.mcpCommands[0].some((arg) => arg.includes("Bearer ${AGENT_DECK_RUN_TOKEN}")));

  // Cursor materializes ${env:VAR} into .cursor/mcp.json during the run
  // and the file is restored afterwards — the token is never on disk.
  const tmp = mkdtempSync(join(tmpdir(), "agent-runner-adapter-http-"));
  try {
    const ws = join(tmp, "ws");
    mkdirSync(ws, { recursive: true });
    let during = null;
    const adapter = createLaunchAdapter("cursor", {
      parentEnv: PARENT_ENV,
      spawnFn: async (plan) => {
        during = JSON.parse(readFileSync(plan.mcpConfigPath, "utf8"));
        return { exitCode: 0, lines: [] };
      },
    });
    const run = await adapter.run(baseSpec({ runtime: "cursor", workspaceRoot: ws, extraMcpServers: [httpDeck] }));
    assert.equal(run.exitCode, 0);
    assert.equal(during.mcpServers["agent-deck"].headers.Authorization, "Bearer ${env:AGENT_DECK_RUN_TOKEN}");
    assert.ok(!JSON.stringify(during).includes(DECK.runToken), "cursor file carries no token during the run");
    assert.ok(!existsSync(join(ws, ".cursor", "mcp.json")), "cursor HTTP config removed after the run");

    // A literal bearer for codex would put the token in argv: refuse.
    assert.throws(
      () => buildLaunchPlan(baseSpec({
        runtime: "codex",
        extraMcpServers: [{ name: "agent-deck", url: "http://vps-fixture.tail0000.ts.net:1110/mcp", headers: { Authorization: `Bearer ${DECK.runToken}` } }],
      }), { parentEnv: PARENT_ENV }),
      /bearer_token_env_var/,
    );
    // A template naming a non-binding variable fails before spawn.
    assert.throws(
      () => buildLaunchPlan(baseSpec({
        runtime: "claude",
        extraMcpServers: [{ name: "agent-deck", url: "http://vps-fixture.tail0000.ts.net:1110/mcp", headers: { Authorization: "Bearer ${NOT_A_BINDING}" } }],
      }), { parentEnv: PARENT_ENV }),
      /not an allowlisted variable/,
    );
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("Dealer readonly reviewer receives the full prompt via stdin on direct and Darwin launches", async () => {
  const root = mkdtempSync(join(tmpdir(), "review-"));
  try {
    const binary = join(root, "codex");
    const prompt = "Review this PR against the task below.\n" + "→\n".repeat(68177) + "end";
    writeFileSync(binary, `#!${process.execPath}
      const fs = require("node:fs");
      fs.writeFileSync("received", fs.readFileSync(0));
    `, { mode: 0o700 });
    const result = await createLaunchAdapter("codex", { parentEnv: PARENT_ENV }).run({
      binary, workspaceRoot: root, scratchDir: root, mode: "readonly", model: "gpt-5.6-sol", prompt,
    });
    assert.equal(result.exitCode, 0);
    assert.equal(result.plan.argv.at(-1), "-");
    assert.equal(readFileSync(join(root, "received"), "utf8"), prompt);
    writeFileSync(join(root, "received"), "");
    const child = api.createDarwinSpawnChild()(result.plan.argv, { cwd: root, input: result.plan.stdin });
    assert.equal((await child.done).exitCode, 0);
    assert.equal(readFileSync(join(root, "received"), "utf8"), prompt);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("claude: AGENT_RUNNER_CLAUDE_CONFIG_DIR on the node becomes the job's CLAUDE_CONFIG_DIR", () => {
  const worker = "/home/fixture/.claude-worker";
  const parentEnv = { PATH: "/usr/bin:/bin", HOME: "/home/fixture", AGENT_RUNNER_CLAUDE_CONFIG_DIR: worker };
  const env = buildChildEnv("claude", baseSpec({ runtime: "claude" }), parentEnv);
  assert.equal(env.CLAUDE_CONFIG_DIR, worker);
  assert.ok(!("AGENT_RUNNER_CLAUDE_CONFIG_DIR" in env), "the node setting itself is not copied");
  // The launch plan carries the same env.
  assert.equal(buildLaunchPlan(baseSpec({ runtime: "claude" }), { parentEnv }).env.CLAUDE_CONFIG_DIR, worker);
  // Other runtimes never get it.
  for (const runtime of ["codex", "cursor"]) {
    assert.ok(!("CLAUDE_CONFIG_DIR" in buildChildEnv(runtime, baseSpec({ runtime }), parentEnv)), runtime);
  }
  // A plain CLAUDE_CONFIG_DIR in the node env is still not copied: only the
  // node setting chooses the jobs' account.
  assert.ok(!("CLAUDE_CONFIG_DIR" in buildChildEnv("claude", baseSpec({ runtime: "claude" }), { PATH: "/usr/bin", CLAUDE_CONFIG_DIR: "/x" })));
  // Unset: the CLI default under HOME.
  assert.ok(!("CLAUDE_CONFIG_DIR" in buildChildEnv("claude", baseSpec({ runtime: "claude" }), { PATH: "/usr/bin" })));
  // A relative path fails before spawn.
  assert.throws(() => buildChildEnv("claude", baseSpec({ runtime: "claude" }), { PATH: "/usr/bin", AGENT_RUNNER_CLAUDE_CONFIG_DIR: "rel/dir" }), /AGENT_RUNNER_CLAUDE_CONFIG_DIR/);
});

test("claude: the sign-in probe checks the account AGENT_RUNNER_CLAUDE_CONFIG_DIR names", () => {
  const seen = [];
  const execFileSyncFn = (_bin, _args, opts) => { seen.push(opts.env.CLAUDE_CONFIG_DIR); };
  const env = { PATH: "/usr/bin", AGENT_RUNNER_CLAUDE_CONFIG_DIR: "/home/fixture/.claude-worker" };
  assert.equal(adaptersModule.probeRuntimeSignIn("claude", { env, binaryAvailable: () => true, execFileSyncFn }).state, "yes");
  adaptersModule.probeRuntimeSignIn("codex", { env, binaryAvailable: () => true, execFileSyncFn });
  assert.deepEqual(seen, ["/home/fixture/.claude-worker", undefined]);
});

test("capability report: discoverLocalCapabilities carries inputFiles:true (node delivers staged inputs)", () => {
  const view = api.discoverLocalCapabilities({
    env: {
      ...PARENT_ENV,
      ANTHROPIC_API_KEY: "fixture-anthropic-key",
      OPENAI_API_KEY: "fixture-openai-key",
      CURSOR_API_KEY: "fixture-cursor-key",
      META_API_KEY: "fixture-meta-key",
    },
    binaryAvailable: () => true,
    fileExists: () => false,
  });
  assert.equal(view.inputFiles, true);
  // Only an explicit true survives sanitization; false/absent stay absent.
  assert.equal(api.sanitizeRuntimeCapabilities({ clients: {}, meta: {}, inputFiles: false }).inputFiles, undefined);
  assert.equal(api.sanitizeRuntimeCapabilities({ clients: {}, meta: {}, inputFiles: true }).inputFiles, true);
});

test("claude MCP config is file-backed 0600 in private scratch and removed on teardown, never in argv", async () => {
  const tmp = mkdtempSync(join(tmpdir(), "agent-runner-claude-mcp-file-"));
  try {
    const scratch = join(tmp, "scratch");
    mkdirSync(scratch, { recursive: true });
    const SENTINEL_BEARER = "sentinel-bearer-do-not-leak-in-argv";
    const spec = baseSpec({
      runtime: "claude",
      scratchDir: scratch,
      extraMcpServers: [{
        name: "agent-deck",
        url: "http://127.0.0.1:1110/mcp",
        headers: { Authorization: `Bearer ${SENTINEL_BEARER}`, "x-agent-deck-deck-id": DECK.deckId },
      }],
    });
    // Pure plan: argv carries only the scratch file path.
    const plan = buildLaunchPlan(spec, { parentEnv: PARENT_ENV });
    assert.ok(!plan.argv.join(" ").includes("Authorization"), "argv has no Authorization");
    assert.ok(!plan.argv.join(" ").includes(SENTINEL_BEARER), "argv has no bearer value");
    assert.equal(plan.claudeMcpConfigPath, join(scratch, "claude-mcp-config.json"));

    let during = null;
    const adapter = createLaunchAdapter("claude", {
      parentEnv: PARENT_ENV,
      spawnFn: async (runPlan) => {
        const cfgArg = runPlan.argv.find((a) => a.startsWith("--mcp-config="));
        const cfgPath = cfgArg.slice("--mcp-config=".length);
        during = {
          cfgPath,
          mode: statSync(cfgPath).mode & 0o777,
          config: JSON.parse(readFileSync(cfgPath, "utf8")),
          argv: [...runPlan.argv],
        };
        return {
          exitCode: 0,
          lines: ['{"type":"system","subtype":"init","session_id":"session-claude-1"}\n'],
        };
      },
    });
    const run = await adapter.run(spec);
    assert.equal(run.exitCode, 0);
    assert.ok(during, "spawner ran with the materialized config present");
    assert.equal(during.cfgPath, join(scratch, "claude-mcp-config.json"));
    assert.equal(during.mode, 0o600, "config file is mode 0600 during the run");
    assert.equal(
      during.config.mcpServers["agent-deck"].headers.Authorization,
      `Bearer ${SENTINEL_BEARER}`,
      "the file carries the same config previously serialized into argv",
    );
    assert.ok(!during.argv.join(" ").includes("Authorization"));
    assert.ok(!during.argv.join(" ").includes(SENTINEL_BEARER));
    assert.ok(!existsSync(during.cfgPath), "config file removed on teardown");
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("claude file-backed MCP config completes the authenticated Deck handshake", async () => {
  const SENTINEL_BEARER = "sentinel-handshake-bearer-value";
  const seen = [];
  const server = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    let body = null;
    try { body = raw ? JSON.parse(raw) : null; } catch { body = null; }
    seen.push({ authorization: req.headers.authorization ?? null, method: body?.method ?? null });
    if (req.headers.authorization !== `Bearer ${SENTINEL_BEARER}`) {
      res.writeHead(401, { "Content-Type": "application/json" });
      return res.end(JSON.stringify({ jsonrpc: "2.0", id: body?.id ?? null, error: { code: -32001, message: "unauthorized" } }));
    }
    res.writeHead(200, { "Content-Type": "application/json", "mcp-session-id": "sess-claude-file" });
    res.end(JSON.stringify({
      jsonrpc: "2.0",
      id: body?.id ?? null,
      result: { protocolVersion: "2025-03-26", capabilities: {}, serverInfo: { name: "fixture-deck", version: "1" } },
    }));
  });
  await new Promise((resolvePromise) => server.listen(0, "127.0.0.1", resolvePromise));
  const tmp = mkdtempSync(join(tmpdir(), "agent-runner-claude-handshake-"));
  try {
    const url = `http://127.0.0.1:${server.address().port}/mcp`;
    const scratch = join(tmp, "scratch");
    mkdirSync(scratch, { recursive: true });
    const capture = join(tmp, "capture.json");
    const fakeClaude = join(tmp, "fake-claude.mjs");
    writeFileSync(fakeClaude, [
      `#!${process.execPath}`,
      'import { readFileSync, statSync, writeFileSync } from "node:fs";',
      'const cfgArg = process.argv.find((a) => a.startsWith("--mcp-config="));',
      'const cfgPath = cfgArg.slice("--mcp-config=".length);',
      'const cfg = JSON.parse(readFileSync(cfgPath, "utf8"));',
      'const deck = cfg.mcpServers["agent-deck"];',
      "const expand = (v) => String(v).replace(/\\$\\{([A-Za-z_][A-Za-z0-9_]*)\\}/g, (_m, name) => process.env[name] ?? \"\");",
      "const headers = {};",
      "for (const [k, v] of Object.entries(deck.headers ?? {})) headers[k] = expand(v);",
      'const res = await fetch(deck.url, { method: "POST", headers: { ...headers, "content-type": "application/json", accept: "application/json, text/event-stream" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "fake-claude", version: "1" } } }) });',
      'writeFileSync(process.env.CAPTURE_PATH, JSON.stringify({ argv: process.argv.slice(2), cfgPath, mode: statSync(cfgPath).mode & 0o777, status: res.status }));',
      'console.log(JSON.stringify({ type: "system", subtype: "init", session_id: "session-claude-1" }));',
      'console.log(JSON.stringify({ type: "result", subtype: "success", result: "Done.", session_id: "session-claude-1" }));',
      "process.exit(res.status === 200 ? 0 : 3);",
      "",
    ].join("\n"));
    chmodSync(fakeClaude, 0o755);

    const adapter = createLaunchAdapter("claude", { parentEnv: PARENT_ENV });
    const run = await adapter.run(baseSpec({
      runtime: "claude",
      workspaceRoot: tmp,
      scratchDir: scratch,
      binary: fakeClaude,
      deck: { url, deckId: DECK.deckId, runToken: SENTINEL_BEARER },
      extraMcpServers: [{
        name: "agent-deck",
        url,
        headers: {
          Authorization: "Bearer ${AGENT_DECK_RUN_TOKEN}",
          "x-agent-deck-deck-id": "${AGENT_DECK_ID}",
        },
      }],
      env: { CAPTURE_PATH: capture },
    }));
    assert.equal(run.exitCode, 0, "fake claude handshake succeeded");
    const captured = JSON.parse(readFileSync(capture, "utf8"));
    assert.equal(captured.status, 200);
    assert.equal(captured.mode, 0o600);
    assert.ok(!captured.argv.join(" ").includes("Authorization"), "argv has no Authorization");
    assert.ok(!captured.argv.join(" ").includes(SENTINEL_BEARER), "argv has no bearer value");
    assert.equal(captured.cfgPath, join(scratch, "claude-mcp-config.json"));
    assert.ok(seen.some((r) => r.method === "initialize" && r.authorization === `Bearer ${SENTINEL_BEARER}`),
      "Deck saw the authenticated initialize handshake");
    assert.ok(!existsSync(captured.cfgPath), "config file removed on teardown");
  } finally {
    server.close();
    rmSync(tmp, { recursive: true, force: true });
  }
});
