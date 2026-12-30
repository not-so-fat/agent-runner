// Claude launches on a Meta-served model (Agent Dealer "Ember Dev",
// `muse-ember-*`) are routed to Meta's Anthropic-compatible API with a
// node-local key; everything else keeps the Anthropic route.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import * as api from "../src/index.js";

const { LaunchAdapterError, buildLaunchPlan, createLaunchAdapter, isMetaClaudeModel, resolveLaunchParentEnv, META_CLAUDE_BASE_URL, discoverLocalCapabilities, checkLaunchCapability } = api;

const PARENT_ENV = { PATH: "/usr/bin:/bin", HOME: "/home/fixture" };
const META_KEY = "meta-key-fixture-value";
const OAUTH = "oauth-token-fixture-value";
const MODEL = "muse-ember-1.1";

function spec(overrides = {}) {
  return {
    runtime: "claude",
    prompt: "Fix the fixture.",
    mode: "edit",
    model: MODEL,
    workspaceRoot: "/workspaces/fixture",
    scratchDir: "/tmp/scratch-fixture",
    ...overrides,
  };
}

test("isMetaClaudeModel matches only claude + muse-ember-*", () => {
  assert.equal(isMetaClaudeModel("claude", MODEL), true);
  assert.equal(isMetaClaudeModel("muse", MODEL), false);
  assert.equal(isMetaClaudeModel("claude", "muse-spark-1.3"), false);
  assert.equal(isMetaClaudeModel("claude", "claude-opus-5-5"), false);
  assert.equal(isMetaClaudeModel("claude", null), false);
});

test("Meta model: Meta base URL, auth token, model aliases, isolated config, no Anthropic auth", () => {
  const parentEnv = { ...PARENT_ENV, ANTHROPIC_API_KEY: "anthropic-key-fixture", CLAUDE_CODE_OAUTH_TOKEN: OAUTH, META_API_KEY: META_KEY };
  const plan = buildLaunchPlan(spec(), { parentEnv });
  assert.deepEqual(plan.argv.slice(0, 7), ["claude", "--print", "--output-format", "stream-json", "--verbose", "--model", MODEL]);
  assert.equal(plan.env.ANTHROPIC_BASE_URL, META_CLAUDE_BASE_URL);
  assert.ok(!("ENABLE_TOOL_SEARCH" in plan.env), "Meta rejects deferred tools without tools.tool_search");
  assert.equal(plan.env.ANTHROPIC_AUTH_TOKEN, META_KEY);
  for (const alias of ["ANTHROPIC_MODEL", "ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL", "ANTHROPIC_DEFAULT_HAIKU_MODEL", "CLAUDE_CODE_SUBAGENT_MODEL"]) {
    assert.equal(plan.env[alias], MODEL, alias);
  }
  assert.equal(plan.env.CLAUDE_CONFIG_DIR, join("/tmp/scratch-fixture", ".claude-meta"));
  assert.equal(plan.env.TMPDIR, "/tmp/scratch-fixture");
  assert.ok(!("ANTHROPIC_API_KEY" in plan.env), "no Anthropic key on a Meta session");
  assert.ok(!("CLAUDE_CODE_OAUTH_TOKEN" in plan.env), "no Anthropic login on a Meta session");
  assert.ok(!("META_API_KEY" in plan.env), "the Meta key reaches the child only as ANTHROPIC_AUTH_TOKEN");
  assert.ok(!JSON.stringify(plan.argv).includes(META_KEY));

  const anthropic = buildLaunchPlan(spec({ model: "claude-opus-5-5" }), { parentEnv });
  assert.equal(anthropic.env.CLAUDE_CODE_OAUTH_TOKEN, OAUTH);
  assert.equal(anthropic.env.ANTHROPIC_API_KEY, "anthropic-key-fixture");
  for (const key of ["ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CONFIG_DIR"]) assert.ok(!(key in anthropic.env), key);
});

test("Meta model with no key fails before spawn; a scratchDir is required", async () => {
  const tmp = mkdtempSync(join(tmpdir(), "runner-meta-"));
  try {
    const noKeyEnv = { ...PARENT_ENV, HOME: tmp, XDG_CONFIG_HOME: join(tmp, "cfg"), CLAUDE_CODE_OAUTH_TOKEN: OAUTH };
    let spawned = 0;
    const adapter = createLaunchAdapter("claude", {
      parentEnv: noKeyEnv,
      spawnFn: () => { spawned += 1; return { exitCode: 0, lines: [] }; },
    });
    assert.throws(
      () => adapter.buildLaunch(spec()),
      (e) => e instanceof LaunchAdapterError && /served by Meta.*no Meta API key/.test(e.message),
    );
    await assert.rejects(adapter.run(spec()), LaunchAdapterError);
    assert.equal(spawned, 0);
    assert.throws(
      () => buildLaunchPlan(spec({ scratchDir: undefined }), { parentEnv: { ...PARENT_ENV, META_API_KEY: META_KEY } }),
      /needs a scratchDir/,
    );
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("the operator's Muse login supplies the key on the node and it is redacted from events", async () => {
  const tmp = mkdtempSync(join(tmpdir(), "runner-meta-"));
  try {
    const env = { ...PARENT_ENV, HOME: tmp, XDG_CONFIG_HOME: join(tmp, "cfg"), CLAUDE_CODE_OAUTH_TOKEN: OAUTH };
    mkdirSync(join(tmp, "cfg", "muse"), { recursive: true });
    writeFileSync(join(tmp, "cfg", "muse", "auth.json"), JSON.stringify({ providers: { meta: { api_key: ` ${META_KEY} ` } } }));
    let seenEnv = null;
    const adapter = createLaunchAdapter("claude", {
      parentEnv: env,
      spawnFn: (plan) => {
        seenEnv = plan.env;
        return {
          exitCode: 0,
          lines: [`{"type":"assistant","message":{"content":[{"type":"text","text":"leak ${META_KEY}"}]},"session_id":"session-meta-1"}\n`],
        };
      },
    });
    assert.equal(adapter.buildLaunch(spec()).env.ANTHROPIC_AUTH_TOKEN, META_KEY);
    const result = await adapter.run(spec());
    assert.equal(seenEnv.ANTHROPIC_AUTH_TOKEN, META_KEY);
    assert.ok(!("CLAUDE_CODE_OAUTH_TOKEN" in seenEnv));
    assert.ok(!JSON.stringify(result.events).includes(META_KEY), "Meta key redacted from events");
    assert.match(result.events[0].text, /\[REDACTED\]/);

    // A non-Meta launch never reads the login file.
    const refuse = { readFile: () => { throw new Error("must not read"); } };
    assert.equal(resolveLaunchParentEnv("claude", { model: "claude-opus-5-5" }, env, refuse), env);
    // META_API_KEY in the node env wins over the login file.
    const envKey = resolveLaunchParentEnv("claude", { model: MODEL }, { ...env, META_API_KEY: "env-key-value" }, refuse);
    assert.equal(envKey.META_API_KEY, "env-key-value");
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("capability discovery agrees with launch setup: missing binary/auth removes availability, either Meta source enables Ember, no credential values published", () => {
  assert.equal(typeof discoverLocalCapabilities, "function", "discovery shares the launch-setup resolver");
  assert.equal(typeof checkLaunchCapability, "function", "setup checks discovery through the shared resolver");
  const tmp = mkdtempSync(join(tmpdir(), "runner-meta-"));
  try {
    const SENTINEL_META = "sentinel-meta-key-do-not-publish";
    const SENTINEL_ANTHROPIC = "sentinel-anthropic-key-do-not-publish";
    const installed = new Set(["claude", "codex", "cursor-agent", "muse"]);
    const binaryAvailable = (name) => installed.has(name);
    const baseEnv = { PATH: "/usr/bin:/bin", HOME: tmp, XDG_CONFIG_HOME: join(tmp, "cfg") };
    const failingProbe = () => { const e = new Error("probe exited 1"); e.status = 1; throw e; };
    const discover = (env, extra = {}) => discoverLocalCapabilities({ env, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe, ...extra });

    // Anthropic auth only: Claude runs Anthropic models, Ember still
    // fails setup — and discovery says exactly the same.
    const anthropicOnly = discover({ ...baseEnv, ANTHROPIC_API_KEY: SENTINEL_ANTHROPIC });
    assert.equal(anthropicOnly.clients.claude.available, true);
    assert.equal(anthropicOnly.clients.claude.provider, "anthropic");
    assert.equal(anthropicOnly.meta.available, false);
    assert.equal(anthropicOnly.ember, false);
    assert.equal(checkLaunchCapability("claude", "claude-opus-5-5", { env: { ...baseEnv, ANTHROPIC_API_KEY: SENTINEL_ANTHROPIC }, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe }).ok, true);
    const emberCheck = checkLaunchCapability("claude", MODEL, { env: { ...baseEnv, ANTHROPIC_API_KEY: SENTINEL_ANTHROPIC }, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe });
    assert.equal(emberCheck.ok, false);
    assert.ok(emberCheck.missing.includes("model:muse-ember-*"));
    assert.ok(emberCheck.missing.includes("provider:meta"));
    assert.throws(
      () => buildLaunchPlan(spec(), { parentEnv: { ...baseEnv, ANTHROPIC_API_KEY: SENTINEL_ANTHROPIC } }),
      /served by Meta.*no Meta API key/,
    );

    // Meta source 1: META_API_KEY in the node env enables Ember in both.
    const envMeta = { ...baseEnv, META_API_KEY: SENTINEL_META };
    const viaEnv = discover(envMeta);
    assert.deepEqual(
      { available: viaEnv.meta.available, source: viaEnv.meta.source, provider: viaEnv.meta.provider },
      { available: true, source: "env", provider: "meta" },
    );
    assert.equal(viaEnv.ember, true);
    assert.equal(viaEnv.clients.claude.providers.includes("meta"), true);
    assert.equal(checkLaunchCapability("claude", MODEL, { env: envMeta, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe }).ok, true);
    assert.equal(buildLaunchPlan(spec(), { parentEnv: envMeta }).env.ANTHROPIC_AUTH_TOKEN, SENTINEL_META);

    // A model-less Claude launch is an Anthropic launch (the client's
    // default model), even when Meta is the node's only credential:
    // discovery offers runtime:claude + Ember, but setup must refuse
    // for lack of Anthropic auth — the Meta key is never routed into
    // a non-Ember launch. An Anthropic-only node runs it fine.
    const metaOnlyDefault = checkLaunchCapability("claude", null, { env: envMeta, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe });
    assert.equal(metaOnlyDefault.ok, false);
    assert.ok(metaOnlyDefault.missing.includes("provider:anthropic"));
    assert.ok(!metaOnlyDefault.missing.includes("runtime:claude"));
    assert.ok(!metaOnlyDefault.missing.includes("model:muse-ember-*"));
    assert.equal(
      checkLaunchCapability("claude", null, { env: { ...baseEnv, ANTHROPIC_API_KEY: SENTINEL_ANTHROPIC }, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe }).ok,
      true,
    );
    assert.equal(
      checkLaunchCapability("claude", "", { env: envMeta, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe }).missing.includes("provider:anthropic"),
      true,
    );

    // Meta source 2: the Muse login fallback enables Ember in both.
    mkdirSync(join(tmp, "cfg", "muse"), { recursive: true });
    writeFileSync(join(tmp, "cfg", "muse", "auth.json"), JSON.stringify({ providers: { meta: { api_key: SENTINEL_META } } }));
    const viaLogin = discover(baseEnv);
    assert.equal(viaLogin.meta.available, true);
    assert.equal(viaLogin.meta.source, "muse-auth");
    assert.equal(viaLogin.ember, true);
    assert.equal(checkLaunchCapability("claude", MODEL, { env: baseEnv, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe }).ok, true);
    assert.equal(buildLaunchPlan(spec(), { parentEnv: resolveLaunchParentEnv("claude", { model: MODEL }, baseEnv) }).env.ANTHROPIC_AUTH_TOKEN, SENTINEL_META);

    // Missing binary removes availability even with usable auth; missing
    // auth removes it even with binary present.
    installed.delete("claude");
    const noBinary = discover(envMeta);
    assert.equal(noBinary.clients.claude.binary, false);
    assert.equal(noBinary.clients.claude.available, false);
    assert.equal(noBinary.ember, false);
    assert.ok(checkLaunchCapability("claude", MODEL, { env: envMeta, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe }).missing.includes("runtime:claude"));
    installed.add("claude");
    const noAuthEnv = { PATH: "/usr/bin:/bin", HOME: join(tmp, "empty-home"), XDG_CONFIG_HOME: join(tmp, "empty-cfg") };
    const noAuth = discover(noAuthEnv);
    assert.equal(noAuth.clients.claude.binary, true);
    assert.equal(noAuth.clients.claude.auth, false);
    assert.equal(noAuth.clients.claude.available, false);
    assert.equal(noAuth.clients.codex.available, false);
    assert.equal(noAuth.clients.cursor.available, false);
    assert.equal(noAuth.clients.muse.available, false);
    assert.ok(checkLaunchCapability("claude", "claude-opus-5-5", { env: noAuthEnv, binaryAvailable, fileExists: () => false, execFileSyncFn: failingProbe }).missing.includes("provider:anthropic"));

    // Sign-in is the CLI's own word (NOT-1410): each runtime's status
    // command decides. A passing probe signs in every probed client
    // with no env key and no login files — the #73 (Claude login file)
    // and #75 (Cursor login file) behaviours now come from the probe,
    // not hand-written file checks — while old-style login/key files
    // alone no longer count as auth.
    const SENTINEL_PROBE = "sentinel-probe-output-do-not-publish";
    // Cursor's probe reads its JSON login report (exit 0 alone proves
    // nothing since NOT-1795); the other probes decide by exit code.
    const passingProbe = (binary) => (binary === "cursor-agent" ? '{"hasAccessToken":true}' : ({}) );
    const viaProbe = discoverLocalCapabilities({ env: noAuthEnv, binaryAvailable, execFileSyncFn: passingProbe });
    for (const runtime of ["claude", "codex", "cursor"]) {
      assert.equal(viaProbe.clients[runtime].state, "yes", `${runtime} probe exit 0 must sign in`);
      assert.equal(viaProbe.clients[runtime].available, true);
    }
    assert.deepEqual(viaProbe.clients.claude.providers, ["anthropic"]);
    assert.deepEqual(viaProbe.clients.codex.providers, ["openai"]);
    assert.deepEqual(viaProbe.clients.cursor.providers, ["cursor"]);
    assert.equal(
      checkLaunchCapability("claude", "claude-opus-5-5", { env: noAuthEnv, binaryAvailable, execFileSyncFn: passingProbe }).ok,
      true,
    );

    // Old-style credential files (Claude login, Codex auth.json, Cursor
    // login/key files) do not sign a client in when its probe fails.
    const claudeDir = join(tmp, "claude-config");
    const codexHome = join(tmp, "codex-home");
    const cursorCfg = join(tmp, "cursor-cfg");
    mkdirSync(claudeDir, { recursive: true });
    mkdirSync(codexHome, { recursive: true });
    mkdirSync(join(cursorCfg, "cursor"), { recursive: true });
    writeFileSync(join(claudeDir, ".credentials.json"), JSON.stringify({ claudeAiOauth: { accessToken: SENTINEL_PROBE } }));
    writeFileSync(join(codexHome, "auth.json"), JSON.stringify({ OPENAI_API_KEY: SENTINEL_PROBE }));
    writeFileSync(join(cursorCfg, "cursor", "auth.json"), JSON.stringify({ accessToken: SENTINEL_PROBE }));
    writeFileSync(join(tmp, "cursor.key"), `${SENTINEL_PROBE}\n`);
    const filesOnlyEnv = {
      ...noAuthEnv,
      CLAUDE_CONFIG_DIR: claudeDir,
      CODEX_HOME: codexHome,
      XDG_CONFIG_HOME: cursorCfg,
      CURSOR_API_KEY_FILE: join(tmp, "cursor.key"),
    };
    const viaFilesOnly = discoverLocalCapabilities({ env: filesOnlyEnv, binaryAvailable, execFileSyncFn: failingProbe });
    for (const runtime of ["claude", "codex", "cursor"]) {
      assert.equal(viaFilesOnly.clients[runtime].auth, false, `${runtime} login files must not count without a passing probe`);
      assert.equal(viaFilesOnly.clients[runtime].available, false);
      assert.equal(viaFilesOnly.clients[runtime].state, "no");
    }
    assert.equal(
      checkLaunchCapability("codex", null, { env: filesOnlyEnv, binaryAvailable, execFileSyncFn: failingProbe }).missing.includes("provider:openai"),
      true,
    );
    assert.ok(!JSON.stringify(viaFilesOnly).includes(SENTINEL_PROBE), "login file contents leaked into capability view");

    // Env keys still count as signed in without a probe.
    const viaEnvKeys = discoverLocalCapabilities({
      env: { ...noAuthEnv, OPENAI_API_KEY: SENTINEL_PROBE, CURSOR_API_KEY: SENTINEL_PROBE },
      binaryAvailable,
      execFileSyncFn: failingProbe,
    });
    assert.equal(viaEnvKeys.clients.codex.available, true);
    assert.equal(viaEnvKeys.clients.cursor.available, true);
    assert.ok(!JSON.stringify(viaEnvKeys).includes(SENTINEL_PROBE), "env key values leaked into capability view");

    // Sentinel credential values never appear in any published view.
    for (const view of [anthropicOnly, viaEnv, viaLogin, noBinary, noAuth]) {
      const published = JSON.stringify(view);
      assert.ok(!published.includes(SENTINEL_META), "Meta sentinel leaked into capability view");
      assert.ok(!published.includes(SENTINEL_ANTHROPIC), "Anthropic sentinel leaked into capability view");
    }
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});
