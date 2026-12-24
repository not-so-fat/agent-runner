// Job contract v2: schema, validator, golden/reject vectors, the v1 -> v2
// converter, the submit door (v2 validation/expansion and v1 conversion),
// submit --dry-run, and the adapter runtime/model read.
//
// Deterministic cases, doubles and virtual time only, no live services.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import {
  JOB_CONTRACT_VERSION,
  convertV1JobToV2,
  validateJobV2,
  prepareJobSubmission,
} from "../src/contract.js";
import { cleanJob, createLeaderGrant } from "../src/protocol.js";
import { createGrantStore } from "../src/grants.js";
import { createJobDispatcher } from "../src/jobs.js";
import { requiredCapabilitiesForJob } from "../src/adapters.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const NOW = 1_700_000_000_000;
const DECK = "7eb62206-f3a3-44d1-99e5-8f40b39be084";

const schema = JSON.parse(readFileSync(join(root, "contract/job.schema.json"), "utf8"));
const vectorFiles = readdirSync(join(root, "contract/vectors"))
  .filter((name) => name.endsWith(".json"))
  .sort();
const rejectFiles = readdirSync(join(root, "contract/vectors/reject"))
  .filter((name) => name.endsWith(".json"))
  .sort();
const readVector = (name) =>
  JSON.parse(readFileSync(join(root, "contract/vectors", name), "utf8"));
const readReject = (name) =>
  JSON.parse(readFileSync(join(root, "contract/vectors/reject", name), "utf8"));

// Minimal checker for the JSON Schema subset contract/job.schema.json uses
// (type, enum, const, pattern, minLength, required, properties,
// additionalProperties:false, oneOf, anyOf). The package has zero
// dependencies, so the schema is checked here rather than with a library.
function schemaErrors(value, node, path = "job") {
  const errors = [];
  if (node.const !== undefined && value !== node.const) {
    errors.push(`${path}: expected ${JSON.stringify(node.const)}, got ${JSON.stringify(value)}`);
  }
  if (node.enum !== undefined && !node.enum.includes(value)) {
    errors.push(`${path}: ${JSON.stringify(value)} is not one of ${node.enum.join(", ")}`);
  }
  if (node.oneOf !== undefined) {
    const matches = node.oneOf.filter((branch) => schemaErrors(value, branch, path).length === 0);
    if (matches.length !== 1) errors.push(`${path}: must match exactly one workspace form`);
    return errors;
  }
  if (node.anyOf !== undefined) {
    if (!node.anyOf.some((branch) => schemaErrors(value, branch, path).length === 0)) {
      errors.push(`${path}: matches no allowed form`);
    }
    return errors;
  }
  if (node.type === "object") {
    if (value === null || typeof value !== "object" || Array.isArray(value)) {
      errors.push(`${path} must be an object`);
      return errors;
    }
    for (const field of node.required ?? []) {
      if (!(field in value)) errors.push(`${path}.${field} is required`);
    }
    if (node.properties !== undefined) {
      for (const [field, child] of Object.entries(value)) {
        if (node.properties[field] !== undefined) {
          errors.push(...schemaErrors(child, node.properties[field], `${path}.${field}`));
        } else if (node.additionalProperties === false) {
          errors.push(`unknown top-level job field: ${field}`);
        }
      }
    }
    return errors;
  }
  if (node.type === "string") {
    if (typeof value !== "string") errors.push(`${path} must be a string`);
    else if (node.minLength !== undefined && value.length < node.minLength) {
      errors.push(`${path} must be at least ${node.minLength} characters`);
    } else if (node.pattern !== undefined && !new RegExp(node.pattern).test(value)) {
      errors.push(`${path} does not match ${node.pattern}`);
    }
  }
  if (node.type === "boolean" && typeof value !== "boolean") {
    errors.push(`${path} must be a boolean`);
  }
  return errors;
}

function leaderGrant(deckIds = [DECK], name = "personal") {
  return structuredClone(createLeaderGrant(name, {
    reference: `grant-ref-leader-${name}-edit-1`,
    deckIds,
    issuedAt: NOW,
    expiresAt: NOW + 3_600_000,
    now: () => NOW,
  }));
}

function harness() {
  let n = 0;
  return createJobDispatcher({ path: ":memory:", now: () => NOW, idGenerator: () => `id-${++n}` });
}

test("the v2 schema is closed and names the v2 fields", () => {
  assert.equal(schema.additionalProperties, false);
  assert.equal(schema.properties.contractVersion.const, "2.0.0");
  assert.deepEqual(
    [...schema.required].sort(),
    ["clientId", "contractVersion", "deckId", "id", "mode", "prompt", "workspace"],
  );
  for (const forbidden of ["owner", "grantId", "accountId", "createdAt", "outbox", "idempotencyKey"]) {
    assert.equal(schema.properties[forbidden], undefined, `${forbidden} is Runner-known, not a v2 field`);
  }
});

test("every golden vector job validates against the schema and the v2 validator", () => {
  assert.deepEqual(vectorFiles, [
    "dealer-developer-mac.json",
    "dealer-developer-vps.json",
    "dealer-reviewer.json",
    "leader-edit.json",
    "leader-portable-mac.json",
    "leader-readonly.json",
    "leader-resume.json",
  ]);
  for (const file of vectorFiles) {
    const { job } = readVector(file);
    assert.deepEqual(schemaErrors(job, schema), [], `${file} job validates against job.schema.json`);
    assert.deepEqual(validateJobV2(job), { ok: true, errors: [], code: null }, `${file} job validates`);
    assert.equal(job.contractVersion, JOB_CONTRACT_VERSION);
  }
});

test("every reject vector fails with its named code, by field name where required", () => {
  assert.ok(rejectFiles.includes("labels.json"), "reject vectors include top-level labels");
  assert.ok(rejectFiles.includes("deck-name.json"), "reject vectors include a deck name deckId");
  assert.ok(rejectFiles.includes("model-null.json"), "reject vectors include model: null");
  assert.ok(rejectFiles.includes("model-empty.json"), "reject vectors include model: empty string");
  for (const file of rejectFiles) {
    const { input, code, error } = readReject(file);
    const check = validateJobV2(input);
    assert.equal(check.ok, false, `${file} is rejected`);
    assert.equal(check.code, code, `${file} carries code ${code}`);
    assert.equal(code, "invalid_job");
    if (error !== undefined) {
      assert.ok(
        check.errors.join("; ").includes(error),
        `${file} error names ${JSON.stringify(error)}; got ${check.errors.join("; ")}`,
      );
    }
    assert.ok(schemaErrors(input, schema).length > 0, `${file} also fails the published schema`);
  }
  const labels = validateJobV2(readReject("labels.json").input);
  assert.match(labels.errors.join("; "), /unknown top-level job field: labels/);
  const deckName = validateJobV2(readReject("deck-name.json").input);
  assert.ok(deckName.errors.includes("deckId must be a deck UUID"));
});

test("the v1 -> v2 converter turns each vector input into its exact v2 job", () => {
  for (const file of vectorFiles) {
    const { input, job } = readVector(file);
    assert.deepEqual(convertV1JobToV2(input), job, `${file}: convertV1JobToV2(input) === job`);
  }
});

test("today's real Dealer shapes convert to valid v2 jobs (null effort omitted)", () => {
  const fixture = JSON.parse(
    readFileSync(join(root, "test/fixtures/dealer-jobs-2026-12-23.json"), "utf8"),
  );
  for (const name of Object.keys(fixture.jobs)) {
    const converted = convertV1JobToV2(structuredClone(fixture.jobs[name]));
    assert.deepEqual(validateJobV2(converted), { ok: true, errors: [], code: null }, `${name} converts to a valid v2 job`);
    assert.ok(!("effort" in converted) || (typeof converted.effort === "string" && converted.effort.length > 0), `${name} effort is omitted or a non-empty string`);
  }
  const nullEffort = convertV1JobToV2(structuredClone(fixture.jobs.dealerNullEffort));
  assert.equal("effort" in nullEffort, false, "a null dealer effort is omitted, never carried as null");
  assert.equal(nullEffort.clientId, "claude");
  assert.deepEqual(nullEffort.workspace.repository, "not-so-fat/agent-dealer");
  const pinned = convertV1JobToV2(structuredClone(fixture.jobs.dealerEffortPinned));
  assert.equal(pinned.effort, "medium");
  assert.equal(pinned.clientId, "codex");
});

test("a v2 submit takes owner and grantId from the grant, dedupes by owner+id, and refuses an unbound deck", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant();
    const { job } = readVector("leader-edit.json");
    const principal = { ownerId: "leader:personal" };
    const first = await dispatcher.submit({ principal, job, grant });
    assert.equal(first.deduplicated, false);
    assert.equal(first.job.id, "leader-edit-1");
    const record = (await dispatcher.list({ principal }))[0];
    assert.equal(record.job.owner.id, "leader:personal", "owner comes from the grant, not the job");
    assert.equal(record.job.grantId, grant.id);
    assert.equal(record.job.idempotencyKey, "leader-edit-1", "id is the dedupe key per owner");
    assert.equal(record.job.outbox[0], "job-events:leader-edit-1");

    const repeat = await dispatcher.submit({ principal, job, grant });
    assert.equal(repeat.deduplicated, true);
    assert.equal(repeat.id, first.id);
    assert.equal((await dispatcher.list({ principal })).length, 1, "no second row");

    const otherGrant = leaderGrant(["11111111-2222-4333-8444-555555555555"]);
    await assert.rejects(
      dispatcher.submit({ principal, job, grant: otherGrant }),
      (error) => error.code === "invalid_job"
        && error.message.includes("job.deckId must match the deck bound to the grant (one of its provisioned deckIds)"),
    );
    assert.equal((await dispatcher.list({ principal })).length, 1);
  } finally {
    dispatcher.close();
  }
});

test("a v1 job in today's Dealer shape is claimed and runs unchanged", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant([DECK], "dealer");
    const { input } = readVector("dealer-reviewer.json");
    input.grantId = grant.id;
    input.owner = { kind: "leader", id: "leader:dealer" };
    const client = (available, provider) => ({
      binary: available, auth: available, available,
      provider: available ? provider : null, providers: available ? [provider] : [],
    });
    await dispatcher.enrollNode({
      nodeId: "node-1",
      capabilities: ["read", "write"],
      labels: { host: "vps" },
      runtimeCapabilities: {
        clients: {
          claude: client(false), codex: client(true, "openai"),
          cursor: client(false), muse: client(false),
        },
        meta: { available: false, source: null, provider: null },
        ember: false,
      },
    });
    const submitted = await dispatcher.submit({
      principal: { ownerId: "leader:dealer" },
      job: structuredClone(input),
      grant: structuredClone(grant),
    });
    assert.equal(submitted.status, "queued");
    const claimed = await dispatcher.claimNext({ nodeId: "node-1" });
    assert.ok(claimed, "the v1 job is claimable exactly as today");
    assert.equal(claimed.jobId, input.id);
    assert.equal(claimed.job.clientId, "codex");
    assert.equal(claimed.job.model, "gpt-5.6-sol");
    assert.equal(claimed.job.dealerJob.effort, "medium", "the retained dealerJob survives the door");
    // The v1 door must not promote dealerJob effort/model to top-level:
    // the submitted v1 job had no top-level effort, so the stored/claimed
    // job must not gain one (on a non-Claude node that would newly pin
    // -c model_reasoning_effort=medium at launch).
    assert.equal("effort" in claimed.job, false, "no top-level effort is injected from dealerJob.effort");
    assert.equal(claimed.job.model, input.model, "top-level model is exactly the v1 submitted model");
    assert.deepEqual(claimed.job, cleanJob(input), "the claimed job equals the cleaned v1 input, unchanged");
    const fence = {
      jobId: claimed.jobId, nodeId: "node-1",
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    await dispatcher.appendLog({ ...fence, stream: "stdout", text: "reviewing\n" });
    await dispatcher.complete({ ...fence, status: "completed", exitCode: 0 });
    const status = await dispatcher.status({ principal: { ownerId: "leader:dealer" }, jobId: input.id });
    assert.equal(status.status, "completed");
  } finally {
    dispatcher.close();
  }
});

test("the door applies the grant deck check to a v1 deck name job exactly as today", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant(["leader", "planner"]);
    const { input } = readVector("leader-edit.json");
    input.deckId = "planner";
    input.grantId = grant.id;
    const submitted = await dispatcher.submit({
      principal: { ownerId: "leader:personal" },
      job: structuredClone(input),
      grant: structuredClone(grant),
    });
    assert.equal(submitted.status, "queued", "a v1 name deckId inside the grant still submits");
    const denied = structuredClone(input);
    denied.id = "leader-edit-denied";
    denied.idempotencyKey = denied.id;
    denied.outbox = [`job-events:${denied.id}`];
    denied.deckId = "unbound-deck";
    await assert.rejects(
      dispatcher.submit({ principal: { ownerId: "leader:personal" }, job: denied, grant: structuredClone(grant) }),
      /job\.deckId must match the deck bound to the grant/,
    );
  } finally {
    dispatcher.close();
  }
});

test("the v1 door keeps top-level model/effort exactly as submitted (dealerJob does not leak)", () => {
  const grant = leaderGrant([DECK], "dealer");
  const base = readVector("dealer-reviewer.json").input;
  base.grantId = grant.id;
  base.owner = { kind: "leader", id: "leader:dealer" };

  // Only dealerJob carries model/effort: the stored job gains neither
  // top-level field, so launch behaviour is exactly as on v1 (a Claude
  // node still reads the retained dealerJob.effort; a Codex node gets
  // no effort/model pin it did not have before).
  const dealerOnly = structuredClone(base);
  delete dealerOnly.model;
  assert.equal("effort" in dealerOnly, false);
  const dealerOnlyVerdict = prepareJobSubmission(dealerOnly, {
    ownerId: "leader:dealer", grant, now: () => NOW,
  });
  assert.equal(dealerOnlyVerdict.ok, true, dealerOnlyVerdict.message);
  assert.equal("model" in dealerOnlyVerdict.job, false, "dealerJob.model is not promoted to top-level model");
  assert.equal("effort" in dealerOnlyVerdict.job, false, "dealerJob.effort is not promoted to top-level effort");
  assert.equal(dealerOnlyVerdict.job.dealerJob.model, "gpt-5.6-sol");
  assert.equal(dealerOnlyVerdict.job.dealerJob.effort, "medium");

  // Top-level fields present in v1 are kept exactly, even when dealerJob
  // disagrees.
  const topLevel = structuredClone(base);
  topLevel.model = "gpt-5.6-sol";
  topLevel.effort = "high";
  const topLevelVerdict = prepareJobSubmission(topLevel, {
    ownerId: "leader:dealer", grant, now: () => NOW,
  });
  assert.equal(topLevelVerdict.ok, true, topLevelVerdict.message);
  assert.equal(topLevelVerdict.job.model, "gpt-5.6-sol");
  assert.equal(topLevelVerdict.job.effort, "high", "the v1 top-level effort wins exactly as submitted");
});

test("prepareJobSubmission rejects v2 labels and model:null by name with invalid_job", () => {
  const grant = leaderGrant();
  for (const file of ["labels.json", "model-null.json"]) {
    const verdict = prepareJobSubmission(readReject(file).input, {
      ownerId: "leader:personal", grant, now: () => NOW,
    });
    assert.equal(verdict.ok, false, file);
    assert.equal(verdict.code, "invalid_job", file);
    assert.match(verdict.message, /invalid_job:/, file);
  }
});

test("dry-run submit validates without storing (dispatcher verdict and count unchanged)", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant();
    const principal = { ownerId: "leader:personal" };
    const { job } = readVector("leader-edit.json");
    const accept = await dispatcher.dryRunSubmit({ principal, job: structuredClone(job), grant });
    assert.equal(accept.accept, true);
    assert.equal(accept.jobId, job.id);
    const rejectLabels = readReject("labels.json").input;
    const rejected = await dispatcher.dryRunSubmit({ principal, job: rejectLabels, grant });
    assert.equal(rejected.accept, false);
    assert.equal(rejected.code, "invalid_job");
    assert.match(rejected.message, /unknown top-level job field: labels/);
    const rejectedDeck = await dispatcher.dryRunSubmit({
      principal, job: readReject("deck-name.json").input, grant,
    });
    assert.equal(rejectedDeck.accept, false);
    assert.equal(rejectedDeck.code, "invalid_job");
    assert.match(rejectedDeck.message, /deckId must be a deck UUID/);
    assert.equal((await dispatcher.list({ principal })).length, 0, "dry-run stored nothing");
  } finally {
    dispatcher.close();
  }
});

test("CLI submit --dry-run prints accept, exits nonzero on reject, and stores nothing", () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-dry-run-"));
  try {
    const bin = join(root, "bin/agent-runner.js");
    const env = { PATH: process.env.PATH };
    const acceptJob = join(dir, "accept.json");
    writeFileSync(acceptJob, JSON.stringify(readVector("leader-edit.json").job));
    const accepted = spawnSync(process.execPath, [bin, "submit", "--dry-run", "--fixture", "--job", acceptJob], {
      cwd: root, encoding: "utf8", env, timeout: 30_000,
    });
    assert.equal(accepted.status, 0, accepted.stderr);
    assert.match(accepted.stdout, /"accept":\s*true/);

    const rejectJob = join(dir, "reject.json");
    writeFileSync(rejectJob, JSON.stringify(readReject("labels.json").input));
    const rejected = spawnSync(process.execPath, [bin, "submit", "--dry-run", "--fixture", "--job", rejectJob], {
      cwd: root, encoding: "utf8", env, timeout: 30_000,
    });
    assert.notEqual(rejected.status, 0, "a rejected dry-run exits nonzero");
    assert.match(rejected.stderr, /invalid_job/);
    assert.match(rejected.stderr, /labels/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("after the door, runtime/model come from clientId and model only", () => {
  assert.deepEqual(
    requiredCapabilitiesForJob({ clientId: "codex", model: "gpt-5.6-sol" }),
    ["runtime:codex", "provider:openai"],
  );
  assert.deepEqual(
    requiredCapabilitiesForJob({
      clientId: "client-deck-1",
      dealerJob: { runtime: "codex_local", model: "gpt-5.6-sol" },
      constraints: { runtime: "codex", model: "gpt-5.6-sol" },
    }),
    [],
    "dealerJob/constraints runtime and model are no longer read",
  );
  assert.ok(
    requiredCapabilitiesForJob({ clientId: "claude", model: "muse-ember-1.1" }).includes("model:muse-ember-*"),
    "an Ember model still derives its model capability from job.model",
  );
  assert.deepEqual(
    requiredCapabilitiesForJob({
      clientId: "client-deck-1",
      constraints: { capabilities: ["runtime:codex", "provider:openai", "custom:cap"] },
    }),
    ["runtime:codex", "provider:openai"],
    "explicit runtime:/model:/provider: entries in constraints.capabilities still merge (as on main)",
  );
});

test("CLI submit --dry-run applies the grant deck check from the local grant registry (opaque credential)", () => {
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-dry-run-registry-"));
  try {
    const dbPath = join(dir, "dispatcher.db");
    const store = createGrantStore({ path: dbPath });
    let issued;
    try {
      issued = store.issue({
        ownerId: "leader:personal",
        deckIds: ["11111111-2222-4333-8444-555555555555"],
      });
    } finally {
      store.close();
    }
    const jobFile = join(dir, "job.json");
    writeFileSync(jobFile, JSON.stringify(readVector("leader-edit.json").job));
    const bin = join(root, "bin/agent-runner.js");
    const result = spawnSync(process.execPath, [bin, "submit", "--dry-run", "--db", dbPath, "--job", jobFile], {
      cwd: root,
      encoding: "utf8",
      timeout: 30_000,
      env: {
        PATH: process.env.PATH,
        HOME: dir,
        AGENT_RUNNER_STATE_DIR: dir,
        AGENT_RUNNER_OWNER_ID: "leader:personal",
        AGENT_RUNNER_GRANT_ID: issued.grantId,
        AGENT_RUNNER_GRANT_REFERENCE: issued.reference,
      },
    });
    assert.notEqual(result.status, 0, "a deck outside the registry grant is rejected by --dry-run");
    assert.match(result.stderr, /job\.deckId must match the deck bound to the grant/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
