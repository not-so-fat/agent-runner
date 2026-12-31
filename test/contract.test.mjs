// Job contract v2 (the only contract Runner accepts): schema, validator,
// golden/reject vectors (including the retired v1 box and Dealer shapes),
// the submit door, submit --dry-run, and the adapter runtime/model read.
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
  validateJobV2,
  prepareJobSubmission,
} from "../src/contract.js";
import { createLeaderGrant } from "../src/protocol.js";
import { createGrantStore } from "../src/grants.js";
import { createJobDispatcher } from "../src/jobs.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import { requiredCapabilitiesForJob } from "../src/adapters.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const NOW = 1_700_000_000_000;
const DECK = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";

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
  if (node.allOf !== undefined) {
    for (const branch of node.allOf) errors.push(...schemaErrors(value, branch, path));
  }
  // `contains` applies to array instances regardless of any sibling
  // `type` (node-report capabilities: each name at most once, so no
  // conflicting versions; minContains 0 makes the name optional).
  if (node.contains !== undefined && Array.isArray(value)) {
    const matches = value.filter((item) => schemaErrors(item, node.contains, path).length === 0).length;
    const min = node.minContains ?? 1;
    if (matches < min) errors.push(`${path} must contain at least ${min} matching item(s), found ${matches}`);
    if (node.maxContains !== undefined && matches > node.maxContains) {
      const name = node.contains?.properties?.name?.const;
      errors.push(`${path} must contain at most ${node.maxContains} matching item(s)${name !== undefined ? ` for ${name}` : ""}, found ${matches} (duplicate capability name)`);
    }
  }
  if (node.not !== undefined && schemaErrors(value, node.not, path).length === 0) {
    errors.push(`${path}: matches forbidden form`);
  }
  if (node.if !== undefined && node.then !== undefined && schemaErrors(value, node.if, path).length === 0) {
    errors.push(...schemaErrors(value, node.then, path));
  }
  if (node.type === "array") {
    if (!Array.isArray(value)) errors.push(`${path} must be an array`);
    else {
      if (node.minItems !== undefined && value.length < node.minItems) errors.push(`${path} must have at least ${node.minItems} items`);
      if (node.maxItems !== undefined && value.length > node.maxItems) errors.push(`${path} must have at most ${node.maxItems} items`);
      if (node.items !== undefined) value.forEach((item, i) => errors.push(...schemaErrors(item, node.items, `${path}[${i}]`)));
    }
    return errors;
  }
  if (node.type === "integer") {
    if (!Number.isInteger(value)) errors.push(`${path} must be an integer`);
    else {
      if (node.minimum !== undefined && value < node.minimum) errors.push(`${path} must be at least ${node.minimum}`);
      if (node.maximum !== undefined && value > node.maximum) errors.push(`${path} must be at most ${node.maximum}`);
    }
    return errors;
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
    // No early return: sibling keywords (type/properties at this level)
    // still apply alongside anyOf in JSON Schema — e.g. placement.node's
    // minLength must fail an empty node even though an anyOf branch
    // requiring `node` is satisfied by its presence.
  }
  if (node.type === undefined && Array.isArray(node.required) && value !== null && typeof value === "object" && !Array.isArray(value)) {
    for (const field of node.required) {
      if (!(field in value)) errors.push(`${path}.${field} is required`);
    }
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
          errors.push(`${path}: unknown field: ${field}`);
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
  const dispatcher = createJobDispatcher({ path: ":memory:", now: () => NOW, idGenerator: () => `id-${++n}` });
  seedDeckKey(dispatcher, DECK);
  return dispatcher;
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
    "dealer-developer-inputs.json",
    "dealer-developer.json",
    "dealer-reviewer.json",
    "leader-browser-edit.json",
    "leader-edit.json",
    "leader-node-pin.json",
    "leader-portable-mac.json",
    "leader-readonly.json",
    "leader-resume.json",
  ]);
  for (const file of vectorFiles) {
    const { job } = readVector(file);
    assert.deepEqual(schemaErrors(job, schema), [], `${file} job validates against job.schema.json`);
    assert.deepEqual(validateJobV2(job), { ok: true, errors: [], code: null }, `${file} job validates`);
    assert.equal(job.contractVersion, JOB_CONTRACT_VERSION);
    assert.equal("input" in readVector(file), false, `${file} carries no v1 converter input`);
  }
});

test("a Mac repository checkout needs no outboxReturn; a Mac local folder still does", () => {
  // Dealer's developer attempt on a Mac (agent-dealer 1.7.2 wire shape):
  // the work returns through the fenced publish of workspace.ref, so no
  // outbox is declared. Refusing it failed every Ember Dev start with
  // invalid_argument (2026-12-23).
  const dealerMac = {
    contractVersion: JOB_CONTRACT_VERSION,
    id: "dealer:33333333-3333-4333-8333-333333333333",
    clientId: "claude",
    mode: "edit",
    deckId: DECK,
    workspace: {
      repository: "not-so-fat/orchard",
      ref: "runner/issue/33333333-3333-4333-8333-333333333333",
      sha: "a".repeat(40),
    },
    prompt: "Implement the ticket.",
    model: "muse-ember-1.1",
    placement: { host: "mac", remote: true },
    audit: { role: "developer", issueId: "issue", attemptId: "33333333-3333-4333-8333-333333333333" },
  };
  assert.deepEqual(schemaErrors(dealerMac, schema), []);
  assert.deepEqual(validateJobV2(dealerMac), { ok: true, errors: [], code: null });

  const leaderMac = {
    contractVersion: JOB_CONTRACT_VERSION,
    id: "leader-portable-mac-2",
    clientId: "claude",
    mode: "edit",
    deckId: DECK,
    workspace: { path: "/workspaces/leader-portable" },
    prompt: "Edit the README on the Mac.",
    placement: { host: "mac", remote: true },
  };
  const verdict = validateJobV2(leaderMac);
  assert.equal(verdict.ok, false);
  assert.equal(verdict.code, "invalid_job");
  assert.ok(verdict.errors.some((e) => e.includes("outboxReturn is required")), verdict.errors.join("; "));
  assert.equal(validateJobV2({ ...leaderMac, outboxReturn: { destination: "briefs" } }).ok, true);
});

test("placement.host names a host class or one node: a node id validates (schema too) and expands to the node pin; host classes stay hosts; empty or conflicting names are rejected", () => {
  const base = {
    contractVersion: JOB_CONTRACT_VERSION,
    id: "leader-named-node-1",
    clientId: "claude",
    mode: "edit",
    deckId: DECK,
    workspace: { path: "/workspaces/leader-portable" },
    prompt: "Edit the README on the named node.",
    placement: { host: "node-b", remote: true },
    outboxReturn: { destination: "briefs", resultFileName: "result.json" },
  };
  assert.deepEqual(schemaErrors(base, schema), [], "a node-id host validates against the schema");
  assert.deepEqual(validateJobV2(base), { ok: true, errors: [], code: null });
  const named = prepareJobSubmission(base, { ownerId: "owner-a" });
  assert.equal(named.ok, true, named.message);
  assert.deepEqual(named.job.placement, { remote: true, node: "node-b" }, "a node-id host is stored as placement.node");
  for (const host of ["mac", "vps"]) {
    const cls = prepareJobSubmission({ ...base, placement: { host, remote: true } }, { ownerId: "owner-a" });
    assert.equal(cls.ok, true, cls.message);
    assert.deepEqual(cls.job.placement, { host, remote: true }, `host class ${host} stays a host`);
  }
  const noOutbox = validateJobV2({ ...base, outboxReturn: undefined });
  assert.ok(noOutbox.errors.some((e) => e.includes("outboxReturn is required")), "a named node off the dispatcher host needs outboxReturn like any pin");
  const empty = validateJobV2({ ...base, placement: { host: "", remote: true } });
  assert.ok(empty.errors.some((e) => e.includes("placement.host must be one of vps, mac, or an enrolled node id")), empty.errors.join("; "));
  const conflict = validateJobV2({ ...base, placement: { host: "node-b", node: "node-c" } });
  assert.equal(conflict.code, "invalid_job");
  assert.ok(conflict.errors.some((e) => e.includes("placement.host names node node-b but placement.node names node node-c")), conflict.errors.join("; "));
  assert.equal(validateJobV2({ ...base, placement: { host: "node-b", node: "node-b" } }).ok, true, "host and node naming the same node agree");
});

test("placement host is optional with remote:true; empty placement and a remote local-folder job without outboxReturn are rejected", () => {
  const base = {
    contractVersion: JOB_CONTRACT_VERSION,
    id: "portable-remote-1",
    clientId: "claude",
    mode: "edit",
    deckId: DECK,
    workspace: {
      repository: "not-so-fat/agent-runner",
      ref: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
      sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    },
    prompt: "Implement the ticket on any capable node.",
    model: "muse-ember-1.1",
    placement: { remote: true },
  };
  assert.deepEqual(schemaErrors(base, schema), [], "remote-only placement validates against the schema");
  assert.deepEqual(validateJobV2(base), { ok: true, errors: [], code: null }, "a repository job with placement {remote:true} validates");

  const empty = { ...base, id: "portable-remote-empty", placement: {} };
  const emptyVerdict = validateJobV2(empty);
  assert.equal(emptyVerdict.ok, false, "an empty placement object is rejected");
  assert.equal(emptyVerdict.code, "invalid_job");
  assert.ok(emptyVerdict.errors.some((e) => e.includes("placement")), emptyVerdict.errors.join("; "));
  assert.ok(schemaErrors(empty, schema).length > 0, "empty placement also fails the published schema");

  const localRemote = { ...base, id: "portable-remote-local", workspace: { path: "/workspaces/portable" } };
  const localVerdict = validateJobV2(localRemote);
  assert.equal(localVerdict.ok, false, "a {path} job with {remote:true} and no outboxReturn is rejected");
  assert.equal(localVerdict.code, "invalid_job");
  assert.ok(localVerdict.errors.some((e) => e.includes("outboxReturn")), localVerdict.errors.join("; "));
  assert.equal(validateJobV2({ ...localRemote, outboxReturn: { destination: "briefs" } }).ok, true, "the same job with outboxReturn validates");
});

test("placement.node pins one named node: golden/reject vectors, schema, protocol validator, node-alone repo job, and the local-folder outboxReturn rule", async () => {
  const { validateJob } = await import("../src/protocol.js");
  const { job: golden } = readVector("leader-node-pin.json");
  assert.deepEqual(golden.placement, { node: "node-b", remote: true });
  assert.ok(golden.outboxReturn && golden.result, "the golden pin job carries outboxReturn and result");
  assert.deepEqual(schemaErrors(golden, schema), [], "leader-node-pin validates against the schema");
  assert.deepEqual(validateJobV2(golden), { ok: true, errors: [], code: null }, "leader-node-pin validates (v2)");
  assert.deepEqual(validateJob({ ...structuredClone(golden), contractVersion: "1.0.0", workspace: { path: golden.workspace.path, ref: "local" } }), { ok: true, errors: [] }, "the protocol validator accepts placement.node on the stored job");

  const repoPinned = {
    contractVersion: JOB_CONTRACT_VERSION,
    id: "node-pin-repo-1",
    clientId: "claude",
    mode: "edit",
    deckId: DECK,
    workspace: { repository: "not-so-fat/agent-runner", ref: "b".repeat(40), sha: "b".repeat(40) },
    prompt: "Run only on node-b.",
    placement: { node: "node-b" },
  };
  assert.deepEqual(schemaErrors(repoPinned, schema), [], "node-alone placement validates against the schema");
  assert.deepEqual(validateJobV2(repoPinned), { ok: true, errors: [], code: null }, "placement {node} alone is accepted for a repository job");

  for (const badNode of ["", 42, null]) {
    const bad = { ...structuredClone(repoPinned), id: `node-pin-bad-${String(badNode)}`, placement: { node: badNode } };
    const verdict = validateJobV2(bad);
    assert.equal(verdict.ok, false, `placement.node ${JSON.stringify(badNode)} is rejected`);
    assert.equal(verdict.code, "invalid_job");
    assert.ok(verdict.errors.some((e) => e.includes("placement.node")), verdict.errors.join("; "));
  }

  const localPinned = { ...structuredClone(repoPinned), id: "node-pin-local-1", workspace: { path: "/workspaces/pinned" }, placement: { node: "node-b", remote: true } };
  const localVerdict = validateJobV2(localPinned);
  assert.equal(localVerdict.ok, false, "a {path} job with placement.node and no outboxReturn is rejected");
  assert.ok(localVerdict.errors.some((e) => e.includes("outboxReturn")), localVerdict.errors.join("; "));
  assert.equal(validateJobV2({ ...localPinned, outboxReturn: { destination: "briefs" } }).ok, true, "the same job with outboxReturn validates");
  // A pin whose host is the dispatcher's own host needs no outboxReturn.
  const localOnDispatcherHost = { ...structuredClone(localPinned), id: "node-pin-local-vps", placement: { node: "node-b", host: "vps" } };
  assert.equal(validateJobV2(localOnDispatcherHost).ok, true, "placement.node with the dispatcher's host needs no outboxReturn");
});

test("every reject vector fails with its named code, by field name where required", () => {
  assert.ok(rejectFiles.includes("labels.json"), "reject vectors include top-level labels");
  assert.ok(rejectFiles.includes("deck-name.json"), "reject vectors include a deck name deckId");
  assert.ok(rejectFiles.includes("model-null.json"), "reject vectors include model: null");
  assert.ok(rejectFiles.includes("model-empty.json"), "reject vectors include model: empty string");
  assert.ok(rejectFiles.includes("placement-empty.json"), "reject vectors include an empty placement object");
  assert.ok(rejectFiles.includes("placement-node-empty.json"), "reject vectors include an empty placement.node");
  assert.ok(rejectFiles.includes("requires-unknown.json"), "reject vectors include an unknown job requirement");
  for (const name of ["input-files-dotdot.json", "input-files-git.json", "input-files-duplicate.json", "input-files-path-workspace.json"]) {
    assert.ok(rejectFiles.includes(name), `reject vectors include ${name}`);
  }
  assert.ok(rejectFiles.includes("v1-box.json"), "reject vectors include today's v1 box shape");
  assert.ok(rejectFiles.includes("v1-dealer.json"), "reject vectors include today's v1 Dealer shape");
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
    // JSON Schema cannot express path uniqueness across entries, so the
    // duplicate-path vector is refused by the validator alone; every
    // other reject vector also fails the published schema.
    if (file !== "input-files-duplicate.json") {
      assert.ok(schemaErrors(input, schema).length > 0, `${file} also fails the published schema`);
    }
  }
  const labels = validateJobV2(readReject("labels.json").input);
  assert.match(labels.errors.join("; "), /unknown top-level job field: labels/);
  const deckName = validateJobV2(readReject("deck-name.json").input);
  assert.ok(deckName.errors.includes("deckId must be a deck UUID"));
});

test("no v1 converter or retired job field remains in src", () => {
  const srcDir = join(root, "src");
  const retired = [
    "idempotencyKey", "owner", "grantId", "accountId", "profileId",
    "requiredScopes", "constraints", "outbox", "callback", "createdAt",
    "resumeAffinity", "dealerJob",
  ];
  // The stored-job schema publishes no retired field.
  for (const field of retired) {
    assert.equal(schema.properties[field], undefined, `${field} is not a v2 field`);
  }
  for (const name of readdirSync(srcDir).filter((f) => f.endsWith(".js"))) {
    let text = readFileSync(join(srcDir, name), "utf8");
    assert.ok(!text.includes("convertV1JobToV2"), `src/${name} has no v1 converter`);
    assert.ok(!text.includes("v1Source"), `src/${name} has no v1-source door path`);
    // The one-time legacy migration in jobs.js is the only place the
    // retired names may appear: it reads them off pre-retirement rows
    // once, backfills the record columns, and strips them from every
    // stored job. Nothing else in src may name them as job fields.
    if (name === "jobs.js") {
      const start = text.indexOf("\n  #ensureJobBindingColumns() {");
      const end = text.indexOf("\n  // Databases created before pull-node registration", start);
      assert.ok(start > 0 && end > start, "jobs.js legacy migration is present to exclude");
      text = text.slice(0, start) + text.slice(end);
    }
    // No reader takes a retired fact off a job-shaped object. (The
    // message type "job.callback.retarget" is a type name, not a field
    // read, so a receiver preceded by a quote does not count.)
    const jobFieldRead = new RegExp(
      `(?<![\\w"'\`])(?:record\\.job|door\\.job|byId\\.job|other\\.job|claim\\.job|goldenEdit|spec|payload|job)\\??\\.(${retired.join("|")})\\b`,
    );
    assert.ok(!jobFieldRead.test(text), `src/${name} reads no retired field off a job`);
    for (const field of ["idempotencyKey", "profileId", "requiredScopes", "resumeAffinity", "dealerJob"]) {
      assert.ok(!new RegExp(`\\b${field}\\b`).test(text), `src/${name} has no ${field}`);
    }
    assert.ok(!/constraints\?\.\s*capabilities|constraints\.capabilities/.test(text), `src/${name} has no constraints.capabilities reader`);
  }
});

test("a retired contractVersion as number 1, string, or missing is refused naming the retired version", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant();
    const principal = { ownerId: "leader:personal" };
    const { job } = readVector("leader-edit.json");
    for (const contractVersion of [1, "1", "1.0.0", undefined]) {
      const candidate = structuredClone(job);
      if (contractVersion === undefined) delete candidate.contractVersion;
      else candidate.contractVersion = contractVersion;
      const verdict = prepareJobSubmission(structuredClone(candidate), {
        ownerId: "leader:personal", grant, now: () => NOW,
      });
      assert.equal(verdict.ok, false, String(contractVersion));
      assert.equal(verdict.code, "invalid_job", String(contractVersion));
      assert.equal(verdict.message, "invalid_job: contractVersion 1 is retired; send 2.0.0", String(contractVersion));
      await assert.rejects(
        dispatcher.submit({ principal, job: structuredClone(candidate), grant }),
        (error) => error.code === "invalid_job"
          && error.message.includes("contractVersion 1 is retired; send 2.0.0"),
        String(contractVersion),
      );
    }
    assert.equal((await dispatcher.list({ principal })).length, 0, "nothing stored");
  } finally {
    dispatcher.close();
  }
});

test("v1 jobs in today's box and Dealer shapes are rejected at submit and nothing is stored", async () => {
  const cases = [
    { file: "v1-box.json", grantName: "personal", ownerId: "leader:personal" },
    { file: "v1-dealer.json", grantName: "dealer", ownerId: "leader:dealer" },
  ];
  for (const { file, grantName, ownerId } of cases) {
    const dispatcher = harness();
    try {
      const grant = leaderGrant([DECK], grantName);
      const { input } = readReject(file);
      assert.equal(input.contractVersion, "1.0.0", file);
      await assert.rejects(
        dispatcher.submit({ principal: { ownerId }, job: structuredClone(input), grant }),
        (error) => error.code === "invalid_job"
          && error.message.includes("invalid_job: contractVersion 1 is retired; send 2.0.0"),
        file,
      );
      assert.equal((await dispatcher.list({ principal: { ownerId } })).length, 0, `${file}: nothing stored`);
      const verdict = prepareJobSubmission(structuredClone(input), {
        ownerId, grant, now: () => NOW,
      });
      assert.equal(verdict.ok, false, file);
      assert.equal(verdict.code, "invalid_job", file);
      assert.equal(verdict.message, "invalid_job: contractVersion 1 is retired; send 2.0.0", file);
    } finally {
      dispatcher.close();
    }
  }
});

test("a v2 submit takes owner and grantId from the grant onto the record, dedupes by owner+id, and refuses an unbound deck", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant();
    const { job } = readVector("leader-edit.json");
    const principal = { ownerId: "leader:personal" };
    const first = await dispatcher.submit({ principal, job, grant });
    assert.equal(first.deduplicated, false);
    assert.equal(first.job.id, "leader-edit-1");
    const record = (await dispatcher.list({ principal }))[0];
    // Owner and grant binding come from the grant onto the record —
    // never from, or onto, the submitted/stored job.
    assert.equal(record.ownerId, "leader:personal", "owner comes from the grant, not the job");
    assert.equal(record.grantId, grant.id);
    for (const retired of [
      "idempotencyKey", "owner", "grantId", "accountId", "profileId",
      "requiredScopes", "constraints", "outbox", "callback", "createdAt",
      "resumeAffinity", "dealerJob",
    ]) {
      assert.equal(retired in record.job, false, `stored job has no ${retired}`);
    }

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

test("a v2 job submitted end to end is claimed and completes", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant([DECK], "dealer");
    const { job: v2job } = readVector("dealer-reviewer.json");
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
      job: structuredClone(v2job),
      grant: structuredClone(grant),
    });
    assert.equal(submitted.status, "queued");
    const claimed = await dispatcher.claimNext({ nodeId: "node-1" });
    assert.ok(claimed, "the v2 job is claimable");
    assert.equal(claimed.jobId, v2job.id);
    assert.equal(claimed.job.clientId, "codex");
    assert.equal(claimed.job.model, "gpt-5.6-sol");
    assert.equal(claimed.job.effort, "medium", "effort is the top-level v2 field");
    const fence = {
      jobId: claimed.jobId, nodeId: "node-1",
      attemptId: claimed.attemptId, fencingToken: claimed.fencingToken,
    };
    await dispatcher.appendLog({ ...fence, stream: "stdout", text: "reviewing\n" });
    await dispatcher.complete({ ...fence, status: "completed", exitCode: 0 });
    const status = await dispatcher.status({ principal: { ownerId: "leader:dealer" }, jobId: v2job.id });
    assert.equal(status.status, "completed");
  } finally {
    dispatcher.close();
  }
});

test("a v2 job whose deckId is a deck name is refused, and a grant holding only deck names is refused", async () => {
  const dispatcher = harness();
  try {
    const grant = leaderGrant();
    const principal = { ownerId: "leader:personal" };
    const { job } = readVector("leader-edit.json");

    const named = structuredClone(job);
    named.id = "leader-edit-named-deck";
    named.deckId = "planner";
    await assert.rejects(
      dispatcher.submit({ principal, job: named, grant: structuredClone(grant) }),
      (error) => error.code === "invalid_job" && error.message.includes("deckId must be a deck UUID"),
    );

    const namesOnlyGrant = leaderGrant();
    namesOnlyGrant.deckId = "leader";
    namesOnlyGrant.deckIds = ["leader", "planner"];
    await assert.rejects(
      dispatcher.submit({
        principal, job: structuredClone(job), grant: namesOnlyGrant,
      }),
      (error) => error.code === "invalid_job" && /deck UUID/.test(error.message),
    );
    assert.equal((await dispatcher.list({ principal })).length, 0, "nothing stored");
  } finally {
    dispatcher.close();
  }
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
    // An empty state dir: never the host's real dispatcher DB.
    const env = { PATH: process.env.PATH, AGENT_RUNNER_STATE_DIR: join(dir, "state") };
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
    [],
    "explicit runtime:/model:/provider: entries are no longer read off a job (the retired capabilities list is gone)",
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

// -- node report v2 / capability selection (NOT-1832, spec only) -------------
//
// These fixtures specify node-report v2 and contextual node selection
// against an enrolled-node fixture inventory. They are contract-level:
// no runtime behavior changes in this slice (the submit door still
// accepts only the pilot `tool:browser` requirement; the conformance
// scheduling gate is a later slice), so the selection fixtures live
// under contract/vectors/node-selection/ rather than the runtime
// golden set above. Legacy vectors stay valid unchanged.

// NOT-1832 fixtures are loaded lazily/guarded: a tree without the
// node-report schema or selection fixtures (e.g. the pre-NOT-1832
// base) must still load this file so the preservation tests above
// (legacy vectors, and the `secrets` exclusion below) actually run
// and report their own verdict instead of being masked by a
// load-time ENOENT. Tests that need these fixtures assert the load
// error is null first, so they fail by name, not by crash.
let nodeReportSchema = null;
let nodeReportLoadError = null;
try {
  nodeReportSchema = JSON.parse(readFileSync(join(root, "contract/node-report.schema.json"), "utf8"));
} catch (error) {
  nodeReportLoadError = error;
}
const selectionDir = join(root, "contract/vectors/node-selection");
const readSelection = (name) =>
  JSON.parse(readFileSync(join(selectionDir, name), "utf8"));
let enrolledFixture = null;
let enrolledLoadError = null;
try {
  enrolledFixture = readSelection("enrolled-nodes.json");
} catch (error) {
  enrolledLoadError = error;
}
const enrolledNodes = enrolledFixture?.nodes ?? [];
const enrolledNodeIds = enrolledNodes.map((node) => node.nodeId);
const KNOWN_REQUIREMENTS = schema.properties.requires.items.enum;
const PROFILE_FAILURE_REASONS = nodeReportSchema?.properties?.profile?.anyOf?.[1]?.properties?.reason?.enum ?? [];

// Requirement strings a node report satisfies: its capability names,
// plus the preserved NOT-1820 mapping — a `browser` capability offers
// the legacy `tool:browser` requirement string.
function offeredRequirements(report) {
  const offered = new Set((report.capabilities ?? []).map((entry) => entry.name));
  if (offered.has("browser")) offered.add("tool:browser");
  return offered;
}

// Contextual selection validation against the enrolled fixture
// inventory: every error names the offending capability or node.
function selectionErrors(job) {
  const errors = [];
  for (const entry of job.requires ?? []) {
    if (!KNOWN_REQUIREMENTS.includes(entry)) {
      errors.push(
        `unknown capability ${JSON.stringify(entry)}: not in the known requirements (${KNOWN_REQUIREMENTS.join(", ")}) or the fixture inventory`,
      );
    }
  }
  const pinned = job.placement?.node;
  if (pinned !== undefined && !enrolledNodeIds.includes(pinned)) {
    errors.push(
      `placement.node ${JSON.stringify(pinned)} is not an enrolled node (enrolled: ${enrolledNodeIds.join(", ")})`,
    );
    return errors;
  }
  const candidates = pinned !== undefined
    ? enrolledNodes.filter((node) => node.nodeId === pinned)
    : enrolledNodes;
  const conforming = candidates.filter((node) => node.report.profile.status === "conforms");
  const knownRequires = (job.requires ?? []).filter((entry) => KNOWN_REQUIREMENTS.includes(entry));
  if (conforming.length === 0) {
    if (pinned !== undefined) {
      const node = candidates[0];
      errors.push(
        `placement.node ${JSON.stringify(pinned)} does not conform (${node.report.profile.reason})`,
      );
    } else if (knownRequires.length > 0) {
      errors.push(
        `no enrolled conforming node offers ${knownRequires.map((entry) => JSON.stringify(entry)).join(", ")}`,
      );
    }
  } else if (knownRequires.length > 0
    // One single conforming candidate must offer EVERY requirement:
    // checking each requirement against a different node would claim
    // a job no node can actually run.
    && !conforming.some((node) => {
      const offered = offeredRequirements(node.report);
      return knownRequires.every((entry) => offered.has(entry));
    })) {
    errors.push(
      `no single enrolled conforming node offers every required capability ${knownRequires.map((entry) => JSON.stringify(entry)).join(", ")}${pinned !== undefined ? ` for pinned node ${JSON.stringify(pinned)}` : " (the requirements are split across nodes)"}`,
    );
  }
  return errors;
}

test("node report v2 schema accepts the enrolled fixture inventory (profile, capabilities, versions)", () => {
  assert.equal(nodeReportLoadError, null, `node-report.schema.json loads (${nodeReportLoadError})`);
  assert.equal(enrolledLoadError, null, `enrolled-nodes fixture loads (${enrolledLoadError})`);
  assert.equal(nodeReportSchema.additionalProperties, false);
  assert.equal(nodeReportSchema.properties.contractVersion.const, "2.0.0");
  assert.deepEqual(
    nodeReportSchema.properties.capabilities.items.properties.name.enum,
    ["os", "arch", "container", "browser", "xcode"],
  );
  // One unambiguous version per capability: the schema caps each
  // capability name at a single entry (contains + maxContains 1).
  const nameClauses = nodeReportSchema.properties.capabilities.allOf ?? [];
  assert.deepEqual(
    nameClauses.map((clause) => clause.contains?.properties?.name?.const).sort(),
    ["arch", "browser", "container", "os", "xcode"],
  );
  for (const clause of nameClauses) {
    assert.equal(clause.minContains, 0, `${clause.contains.properties.name.const} is optional`);
    assert.equal(clause.maxContains, 1, `${clause.contains.properties.name.const} appears at most once`);
  }
  assert.ok(enrolledNodeIds.includes("node-b"), "the pinned node from leader-node-pin is enrolled");
  for (const node of enrolledNodes) {
    assert.equal(node.report.nodeId, node.nodeId, `${node.nodeId}: report names its node`);
    assert.deepEqual(
      schemaErrors(node.report, nodeReportSchema),
      [],
      `${node.nodeId}: report validates against node-report.schema.json`,
    );
  }
  const byId = Object.fromEntries(enrolledNodes.map((node) => [node.nodeId, node.report]));
  assert.equal(byId["node-b"].profile.status, "conforms");
  assert.ok(offeredRequirements(byId["node-b"]).has("container"), "node-b offers container");
  assert.ok(offeredRequirements(byId["node-b"]).has("tool:browser"), "node-b's browser capability offers tool:browser");
  const failed = enrolledNodes.filter((node) => node.report.profile.status === "failed");
  assert.ok(failed.length > 0, "the fixture inventory carries a failed-profile node");
  for (const node of failed) {
    assert.ok(
      PROFILE_FAILURE_REASONS.includes(node.report.profile.reason),
      `${node.nodeId}: failed profile carries a fixed reason (${node.report.profile.reason})`,
    );
  }
});

test("the v2 job schema closes requires to tool:browser plus the node-report capability names", () => {
  assert.deepEqual(KNOWN_REQUIREMENTS, ["tool:browser", "os", "arch", "container", "xcode"]);
  assert.equal(schema.properties.secrets, undefined, "the unapproved secrets field is excluded entirely");
});

test("contract fixtures accept v2 and requires [\"container\"] with a known pin against the enrolled fixture", () => {
  const { job } = readSelection("leader-container-pin.json");
  assert.equal(job.contractVersion, "2.0.0");
  assert.deepEqual(job.requires, ["container"]);
  assert.equal(job.placement.node, "node-b", "the pin names an enrolled node");
  assert.ok(enrolledNodeIds.includes(job.placement.node));
  assert.deepEqual(schemaErrors(job, schema), [], "the job validates against job.schema.json");
  assert.deepEqual(selectionErrors(job), [], "contextual selection against the fixture inventory accepts it");
});

test("the preserved tool:browser requirement is satisfied by an enrolled browser capability", () => {
  const { job } = readVector("leader-browser-edit.json");
  assert.deepEqual(job.requires, ["tool:browser"]);
  assert.deepEqual(selectionErrors(job), [], "an enrolled conforming node offers browser (tool:browser)");
});

test("unknown capability and unenrolled node examples each identify the offending name against the fixture inventory", () => {
  const unknownCapability = readSelection("reject/requires-unknown-capability.json");
  const capabilityErrors = selectionErrors(unknownCapability.input);
  assert.equal(capabilityErrors.length, 1, capabilityErrors.join("; "));
  assert.ok(capabilityErrors[0].includes(unknownCapability.offendingName), capabilityErrors[0]);
  assert.ok(capabilityErrors[0].includes("unknown capability"), capabilityErrors[0]);
  assert.ok(schemaErrors(unknownCapability.input, schema).length > 0, "also fails the published schema enum");

  const unenrolled = readSelection("reject/placement-unenrolled-node.json");
  const nodeErrors = selectionErrors(unenrolled.input);
  assert.equal(nodeErrors.length, 1, nodeErrors.join("; "));
  assert.ok(nodeErrors[0].includes(unenrolled.offendingName), nodeErrors[0]);
  assert.ok(nodeErrors[0].includes("not an enrolled node"), nodeErrors[0]);
  assert.ok(nodeErrors[0].includes("node-b"), "names the enrolled inventory it was checked against");
});

test("node report v2 rejects malformed profile status/reason pairs and unknown capability names by path", () => {
  assert.equal(nodeReportLoadError, null, `node-report.schema.json loads (${nodeReportLoadError})`);
  const cases = [
    ["reject/profile-conforms-with-reason.json", "profile"],
    ["reject/profile-failed-unknown-reason.json", "profile"],
    ["reject/profile-missing-version.json", "profile.version"],
    ["reject/capability-unknown-name.json", "capabilities"],
    ["reject/capability-duplicate-name.json", "capabilities"],
  ];
  for (const [file, pathPart] of cases) {
    const { report } = readSelection(file);
    const errors = schemaErrors(report, nodeReportSchema);
    assert.ok(errors.length > 0, `${file} is rejected by node-report.schema.json`);
    assert.ok(errors.join("; ").includes(pathPart), `${file} error names ${pathPart}; got ${errors.join("; ")}`);
  }
});

test("a node report cannot give one capability two conflicting versions", () => {
  assert.equal(nodeReportLoadError, null, `node-report.schema.json loads (${nodeReportLoadError})`);
  const { report } = readSelection("reject/capability-duplicate-name.json");
  const [first, second] = report.capabilities;
  assert.equal(first.name, second.name, "both entries name the same capability");
  assert.notEqual(first.version, second.version, "with conflicting versions");
  const errors = schemaErrors(report, nodeReportSchema);
  assert.ok(errors.length > 0, `duplicate ${first.name} entries are rejected; got ${errors.join("; ")}`);
  assert.ok(errors.join("; ").includes("capabilities"), errors.join("; "));
  assert.ok(errors.join("; ").includes(first.name), errors.join("; "));
});

test("an unpinned job is not satisfied by splitting its requirements across different nodes", () => {
  assert.equal(enrolledLoadError, null, `enrolled-nodes fixture loads (${enrolledLoadError})`);
  // The fixture split this vector relies on: container and xcode are
  // each offered, but by different conforming nodes.
  const byId = Object.fromEntries(enrolledNodes.map((node) => [node.nodeId, node.report]));
  assert.ok(offeredRequirements(byId["node-b"]).has("container"), "node-b offers container");
  assert.ok(!offeredRequirements(byId["node-b"]).has("xcode"), "node-b does not offer xcode");
  assert.ok(offeredRequirements(byId["node-mac-1"]).has("xcode"), "node-mac-1 offers xcode");
  assert.ok(!offeredRequirements(byId["node-mac-1"]).has("container"), "node-mac-1 does not offer container");

  const split = readSelection("reject/requires-split-across-nodes.json");
  assert.equal(split.input.placement, undefined, "the split job is unpinned");
  assert.deepEqual(schemaErrors(split.input, schema), [], "the job itself is schema-valid");
  const errors = selectionErrors(split.input);
  assert.equal(errors.length, 1, errors.join("; "));
  assert.ok(errors[0].includes("no single"), errors[0]);
  for (const name of split.offendingNames) {
    assert.ok(errors[0].includes(name), `${errors[0]} names ${name}`);
  }
  // Each requirement alone is satisfiable by one node; together they
  // are not — the failure is the split, not either capability.
  assert.deepEqual(selectionErrors({ ...structuredClone(split.input), id: "split-container-only", requires: ["container"] }), []);
  assert.deepEqual(selectionErrors({ ...structuredClone(split.input), id: "split-xcode-only", requires: ["xcode"] }), []);
});

test("the unapproved secrets field is excluded: job schema has none and validateJobV2 rejects it by name", () => {
  assert.equal(schema.properties.secrets, undefined);
  // Built inline from a legacy golden job (present since before
  // NOT-1832) so this test exercises the secrets criterion on its own
  // — including on a tree without the node-report fixtures — instead
  // of being masked by an unrelated fixture load. The published
  // secrets.json reject vector is covered by the reject-vector loop
  // above when that fixture is present.
  const input = structuredClone(readVector("leader-edit.json").job);
  input.id = "leader-edit-secrets-1";
  input.secrets = { value: "redacted-placeholder" };
  const verdict = validateJobV2(input);
  assert.equal(verdict.ok, false, verdict.errors.join("; "));
  assert.equal(verdict.code, "invalid_job");
  assert.ok(verdict.errors.join("; ").includes("secrets"), verdict.errors.join("; "));
  assert.ok(schemaErrors(input, schema).length > 0, "also fails the published schema");
});

test("inputFiles over the per-file and total size limits are refused invalid_job naming inputFiles", () => {
  const { job } = readVector("dealer-developer-inputs.json");
  const tooBig = structuredClone(job);
  tooBig.inputFiles[0].sizeBytes = 104857601;
  const bigVerdict = validateJobV2(tooBig);
  assert.equal(bigVerdict.ok, false);
  assert.equal(bigVerdict.code, "invalid_job");
  assert.ok(bigVerdict.errors.some((e) => e.includes("inputFiles")), bigVerdict.errors.join("; "));

  const tooMuch = structuredClone(job);
  tooMuch.inputFiles = [0, 1, 2].map((i) => ({
    path: `a/file-${i}.bin`,
    sha256: "a".repeat(64),
    sizeBytes: 104857600,
  }));
  const totalVerdict = validateJobV2(tooMuch);
  assert.equal(totalVerdict.ok, false);
  assert.equal(totalVerdict.code, "invalid_job");
  assert.ok(totalVerdict.errors.some((e) => e.includes("inputFiles")), totalVerdict.errors.join("; "));
});
