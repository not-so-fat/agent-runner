// Claude launches on a Meta-served model (Agent Dealer "Ember Dev",
// `muse-ember-*`) are routed to Meta's Anthropic-compatible API with a
// node-local key; everything else keeps the Anthropic route.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import * as api from "../src/index.js";

const { LaunchAdapterError, buildLaunchPlan, createLaunchAdapter, isMetaClaudeModel, resolveLaunchParentEnv, META_CLAUDE_BASE_URL } = api;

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
