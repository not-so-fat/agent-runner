// Dealer → Runner job contract, checked against real Dealer jobs.
//
// test/fixtures/dealer-jobs-2026-12-23.json holds two jobs agent-dealer
// actually submitted on 2026-12-23, copied read-only from the dispatcher
// store (jobs.job_json) with the prompt, accountId and grantId redacted.
// They are the producer's real wire shape, not a hand-written guess, so a
// Runner schema change that would refuse what Dealer sends fails here.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { validateJob, SCHEMAS } from "../src/index.js";

const fixture = JSON.parse(
  readFileSync(new URL("./fixtures/dealer-jobs-2026-12-23.json", import.meta.url), "utf8"),
);
const real = (name) => structuredClone(fixture.jobs[name]);

test("a real Dealer job with an effort pin validates against validateJob", () => {
  const job = real("dealerEffortPinned");
  assert.equal(job.dealerJob.effort, "medium", "fixture is the captured effort-pinned job");
  assert.deepEqual(validateJob(job), { ok: true, errors: [] });
});

test("a real Dealer job with no effort validates once effort is omitted, and null is refused by name", () => {
  const captured = real("dealerNullEffort");
  // As captured on 2026-12-23, Dealer sent `effort: null`. Unset effort
  // is omitted, never null: the only error left is that one, named.
  assert.equal(captured.dealerJob.effort, null);
  assert.deepEqual(validateJob(captured).errors, ["dealerJob.effort must be a non-empty string when present"]);
  const omitted = real("dealerNullEffort");
  delete omitted.dealerJob.effort;
  assert.deepEqual(validateJob(omitted), { ok: true, errors: [] });
});

test("SCHEMAS.dealerJob names every field Dealer sends, with its type", () => {
  for (const name of Object.keys(fixture.jobs)) {
    const { dealerJob } = fixture.jobs[name];
    assert.deepEqual(
      Object.keys(dealerJob).filter((f) => !SCHEMAS.dealerJob.fields.includes(f)),
      [],
      `${name}: every dealerJob field is declared`,
    );
    assert.deepEqual(
      Object.keys(dealerJob.permissionPolicy).filter((f) => !SCHEMAS.dealerJob.permissionPolicy.fields.includes(f)),
      [],
      `${name}: every permissionPolicy field is declared`,
    );
  }
  assert.deepEqual([...SCHEMAS.dealerJob.fields], Object.keys(SCHEMAS.dealerJob.types));
  assert.deepEqual([...SCHEMAS.dealerJob.permissionPolicy.fields], [
    "worktreeWrite", "outboundMutation", "publishReview", "resolveHumanAction",
  ]);
});

test("dealerJob stays closed and typed: unknown fields and wrong types are refused by name", () => {
  const job = real("dealerEffortPinned");
  const errorsFor = (dealerJob) => validateJob({ ...job, dealerJob }).errors.join("; ");
  assert.match(errorsFor({ ...job.dealerJob, rol: "reviewer" }), /dealerJob\.rol is not a supported dealerJob field/);
  assert.match(
    errorsFor({ ...job.dealerJob, permissionPolicy: { ...job.dealerJob.permissionPolicy, publishReviw: true } }),
    /dealerJob\.permissionPolicy\.publishReviw is not a supported permissionPolicy field/,
  );
  assert.match(
    errorsFor({ ...job.dealerJob, permissionPolicy: { ...job.dealerJob.permissionPolicy, worktreeWrite: "yes" } }),
    /dealerJob\.permissionPolicy\.worktreeWrite must be a boolean/,
  );
  assert.match(errorsFor({ ...job.dealerJob, role: "" }), /dealerJob\.role must be a non-empty string/);
  assert.match(errorsFor({ ...job.dealerJob, issueId: null }), /dealerJob\.issueId must be a non-empty string/);
  assert.match(errorsFor({ ...job.dealerJob, model: 42 }), /dealerJob\.model must be a non-empty string or null/);
  assert.match(errorsFor({ ...job.dealerJob, deckCorrelationId: "" }), /dealerJob\.deckCorrelationId must be a non-empty string or null/);
  assert.match(errorsFor({ ...job.dealerJob, effort: "ultra" }), /dealerJob\.effort ultra is not valid for codex/);
  // Verification-only Dealer fields never reach the wire (Dealer refuses
  // verification jobs before submit), so they stay undeclared.
  assert.match(errorsFor({ ...job.dealerJob, commands: ["npm test"] }), /dealerJob\.commands is not a supported dealerJob field/);
});
