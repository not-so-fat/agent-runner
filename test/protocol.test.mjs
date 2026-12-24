// Focused v1 contract checks for @not-so-fat/agent-runner/protocol.
//
// Three deterministic cases, doubles and virtual time only, no live service
// calls: (1) Deck readonly/edit jobs and Dealer attempt submit/completion
// golden vectors round-trip through the public exports, (2) lifecycle
// fixtures cover queued (with reason), running, completed, failed, canceled
// and lost, with sequenced cursor replay, (3) boundary validation rejects
// unknown contract major, absent scope, stale event shape, stale lease
// fences, malformed grant transitions and secret-bearing payloads.

import { test } from "node:test";
import assert from "node:assert/strict";

import * as api from "../src/index.js";
import * as protocolModule from "../src/protocol.js";

const NOW = 1_700_000_000_000;
const now = () => NOW;

const {
  GOLDEN_VECTORS,
  validateJob,
  validateJobForGrant,
  validateGrant,
  validateGrantShape,
  validateGrantForScope,
  validateNodeEnrol,
  validateNodeHeartbeat,
  validateLeaseFence,
  checkLeaseFence,
  assertLeaseFenceCurrent,
  validateClaim,
  validateEvent,
  validateEventSequence,
  validateJobStatus,
  validateAttemptSubmit,
  validateAttemptCompletion,
  createJobMessage,
  createEnrolMessage,
  createHeartbeatMessage,
  createClaimMessage,
  createAttemptSubmit,
  createAttemptCompletion,
  createAttemptSubmitMessage,
  createAttemptCompletionMessage,
  createGrantIssueMessage,
  createGrantRenewMessage,
  createGrantRevokeMessage,
  createClaim,
  renewGrant,
  revokeGrant,
  createCursor,
  createLeaderGrant,
  grantDeckIds,
  encodeCursor,
  parseCursor,
  replayEvents,
  assertMessage,
  CONTRACT_VERSION,
  CONTRACT_MAJOR,
  JOB_STATUSES,
} = api;

const roundTrip = (value) => JSON.parse(JSON.stringify(value));

test("Deck readonly/edit and Dealer attempt vectors round-trip through public exports", () => {
  // Main entry and the protocol subpath expose the same contract surface.
  assert.equal(api.GOLDEN_VECTORS, protocolModule.GOLDEN_VECTORS);
  assert.equal(api.validateJob, protocolModule.validateJob);
  assert.equal(CONTRACT_VERSION, "1.0.0");
  assert.equal(CONTRACT_MAJOR, 1);

  const v = GOLDEN_VECTORS;

  // Deck readonly job: valid alone and against its readonly grant.
  assert.deepEqual(validateJob(roundTrip(v.deckReadonlyJob)), { ok: true, errors: [] });
  assert.deepEqual(
    validateJobForGrant(roundTrip(v.deckReadonlyJob), roundTrip(v.deckReadonlyGrant), { now }),
    { ok: true, errors: [] },
  );
  const readonlyMessage = createJobMessage(roundTrip(v.deckReadonlyJob), { now });
  assert.equal(readonlyMessage.type, "job.request");
  assert.deepEqual(validateJob(roundTrip(readonlyMessage.payload)), { ok: true, errors: [] });
  assertMessage(roundTrip(readonlyMessage));

  // Deck edit job: valid against its edit grant, not against the readonly grant.
  assert.deepEqual(validateJob(roundTrip(v.deckEditJob)), { ok: true, errors: [] });
  assert.equal(validateJobForGrant(roundTrip(v.deckEditJob), roundTrip(v.deckEditGrant), { now }).ok, true);
  assert.equal(
    validateJobForGrant(roundTrip(v.deckEditJob), roundTrip(v.deckReadonlyGrant), { now }).ok,
    false,
  );

  // Node enrol / heartbeat / claim + lease fence (Dealer side).
  assert.deepEqual(validateNodeEnrol(roundTrip(v.nodeEnrol)), { ok: true, errors: [] });
  assert.deepEqual(validateNodeHeartbeat(roundTrip(v.nodeHeartbeat)), { ok: true, errors: [] });
  assert.deepEqual(validateLeaseFence(roundTrip(v.leaseFence), { now }), { ok: true, errors: [] });
  assert.equal(checkLeaseFence(roundTrip(v.leaseFence), v.leaseFence.fencingToken, { now }).ok, true);
  assert.deepEqual(
    validateClaim(roundTrip(v.claim), {
      job: roundTrip(v.deckEditJob),
      node: roundTrip(v.nodeEnrol),
      now,
    }),
    { ok: true, errors: [] },
  );
  assert.equal("weight" in createClaim({ ...v.claim, weight: 4 }, { now }), false);
  assert.equal(createEnrolMessage(roundTrip(v.nodeEnrol), { now }).type, "node.enrol");
  assert.equal(createHeartbeatMessage(roundTrip(v.nodeHeartbeat), { now }).type, "node.heartbeat");
  assert.equal(createClaimMessage(roundTrip(v.claim), { now }).type, "node.claim");

  // Dealer attempt submit -> completion, bound by the same lease fence.
  const lease = roundTrip(v.leaseFence);
  const submit = roundTrip(v.dealerAttemptSubmit);
  const completion = roundTrip(v.dealerAttemptCompletion);
  assert.deepEqual(validateAttemptSubmit(submit), { ok: true, errors: [] });
  assert.deepEqual(validateAttemptSubmit(submit, { lease, now }), { ok: true, errors: [] });
  assert.match(validateAttemptSubmit(submit, lease).errors.join("; "), /expired/, "positional lease form is checked");
  assert.deepEqual(validateAttemptCompletion(completion, submit), { ok: true, errors: [] });
  assert.deepEqual(validateAttemptCompletion(completion, submit, { lease, now }), { ok: true, errors: [] });
  assert.deepEqual(validateAttemptCompletion(completion, undefined, { lease, now }), { ok: true, errors: [] });
  const mismatched = { ...completion, fencingToken: 99 };
  assert.equal(validateAttemptCompletion(mismatched, submit).ok, false);
  assert.equal(createAttemptSubmit(roundTrip(submit), { lease, now }).attemptId, submit.attemptId);
  assert.equal(createAttemptCompletion(roundTrip(completion), submit, { lease, now }).attemptId, completion.attemptId);
  assert.equal(createAttemptSubmitMessage(submit, { lease, now }).type, "attempt.submit");
  assert.equal(
    createAttemptCompletionMessage(completion, { submit: roundTrip(submit), lease, now }).type,
    "attempt.complete",
  );

  // Grant issue / renew / revoke lifecycle on virtual time.
  assert.deepEqual(validateGrant(roundTrip(v.deckEditGrant), { now }), { ok: true, errors: [] });
  assert.equal(validateGrantForScope(roundTrip(v.deckEditGrant), "job.edit", { now }).ok, true);
  assert.equal(createGrantIssueMessage(roundTrip(v.deckEditGrant), { now }).type, "grant.issue");
  const renewed = renewGrant(roundTrip(v.deckEditGrant), { expiresAt: NOW + 7_200_000, now });
  assert.equal(renewed.expiresAt, NOW + 7_200_000);
  assert.deepEqual(validateGrantShape(renewed), { ok: true, errors: [] });
  assert.equal(validateGrant(renewed, { now }).ok, true);
  assert.equal(createGrantRenewMessage(renewed, { now }).type, "grant.renew");
  const revoked = revokeGrant(roundTrip(v.deckEditGrant), { reason: "rotated", now });
  assert.equal(revoked.status, "revoked");
  assert.deepEqual(validateGrantShape(revoked), { ok: true, errors: [] });
  assert.equal(validateGrant(revoked, { now }).ok, false);
  assert.equal(createGrantRevokeMessage(revoked, { now }).type, "grant.revoke");
});

test("lifecycle fixtures cover all six statuses with sequenced cursor replay", () => {
  const v = GOLDEN_VECTORS;

  assert.deepEqual([...JOB_STATUSES].sort(), [
    "canceled",
    "completed",
    "failed",
    "lost",
    "queued",
    "running",
  ]);
  const statuses = roundTrip(v.statuses);
  assert.deepEqual(statuses.map((s) => s.status).sort(), [...JOB_STATUSES].sort());
  for (const snapshot of statuses) {
    assert.deepEqual(validateJobStatus(snapshot), { ok: true, errors: [] }, snapshot.status);
  }
  const queued = statuses.find((s) => s.status === "queued");
  assert.ok(queued.reason.length > 0, "queued fixture carries a reason");
  assert.equal(validateJobStatus({ ...queued, reason: "" }).ok, false);

  // Sequenced events for the edit job: queued -> running -> log -> artifact -> completed.
  const events = roundTrip(v.events);
  assert.deepEqual(events.map((e) => e.seq), [1, 2, 3, 4, 5]);
  for (const event of events) {
    assert.deepEqual(validateEvent(event), { ok: true, errors: [] }, `seq ${event.seq}`);
    assert.equal(checkLeaseFence(roundTrip(v.leaseFence), event.fencingToken, { now }).ok, true);
  }
  assert.deepEqual(validateEventSequence(events), { ok: true, errors: [] });

  // The failed / canceled / lost terminal fixtures are valid terminal events.
  for (const event of roundTrip(v.terminalEvents)) {
    assert.deepEqual(validateEvent(event), { ok: true, errors: [] }, event.payload.status);
    assert.ok(["failed", "canceled", "lost"].includes(event.payload.status));
  }

  // Cursor replay: from after seq 2, exactly seqs 3..5 come back, in order.
  const cursor = createCursor({ jobId: v.deckEditJob.id, afterSeq: 2 });
  const encoded = encodeCursor(cursor);
  assert.deepEqual(parseCursor(encoded), cursor);
  assert.deepEqual(replayEvents(events, encoded).map((e) => e.seq), [3, 4, 5]);
  assert.deepEqual(replayEvents(events, cursor).map((e) => e.seq), [3, 4, 5]);
  assert.deepEqual(replayEvents(events, createCursor({ jobId: v.deckEditJob.id, afterSeq: 5 })), []);

  // Sequence integrity: duplicates and gaps fail.
  assert.equal(validateEventSequence([events[0], events[0]]).ok, false);
  assert.equal(validateEventSequence([events[0], events[2]]).ok, false);
});

test("boundaries reject unknown major, absent scope, stale event shape and secrets", () => {
  const v = GOLDEN_VECTORS;

  // Unknown contract major fails on job, grant and cursor.
  assert.equal(validateJob({ ...roundTrip(v.deckEditJob), contractVersion: "2.0.0" }).ok, false);
  assert.equal(validateJob({ ...roundTrip(v.deckEditJob), contractVersion: "0.9.0" }).ok, false);
  assert.equal(validateGrant({ ...roundTrip(v.deckEditGrant), contractVersion: "2.0.0" }, { now }).ok, false);
  assert.throws(() => parseCursor("v2.eyJqb2JJZCI6IngiLCJhZnRlclNlcSI6MX0"), /cursor/);

  // Absent scope fails: empty grant scopes, unknown scope, job without requiredScopes.
  assert.equal(validateGrant({ ...roundTrip(v.deckEditGrant), scopes: [] }, { now }).ok, false);
  assert.equal(validateGrant({ ...roundTrip(v.deckEditGrant), scopes: ["job.fly"] }, { now }).ok, false);
  const scopeless = roundTrip(v.deckEditJob);
  delete scopeless.requiredScopes;
  assert.equal(validateJob(scopeless).ok, false);
  assert.equal(validateJob({ ...roundTrip(v.deckEditJob), requiredScopes: [] }).ok, false);
  assert.equal(
    validateJob({ ...roundTrip(v.deckEditJob), requiredScopes: ["job.readonly"] }).ok,
    false,
    "edit job must require the edit scope",
  );
  assert.equal(validateGrantForScope(roundTrip(v.deckReadonlyGrant), "job.edit", { now }).ok, false);

  // (Published job schema / unknown-field / effort-admission cases live in
  // the dedicated tests below so each fails independently on its own.)

  // Expired and revoked grants fail on virtual time.
  assert.equal(validateGrant(roundTrip(v.deckEditGrant), { now: () => NOW + 99_000_000 }).ok, false);

  // Grant lifecycle builders reject malformed grants: every required field
  // of SCHEMAS.grant is enforced, scopes must be known, and the grant state
  // must match the operation (issue/renew carry active, revoke carries revoked).
  const grantBuilders = [createGrantIssueMessage, createGrantRenewMessage, createGrantRevokeMessage];
  const malformed = { contractVersion: "1.0.0", id: "g", scopes: ["job.edit"] };
  for (const build of grantBuilders) {
    assert.throws(() => build({ ...malformed }, { now }), /invalid grant/);
  }
  assert.equal(validateGrantShape({ ...malformed }).ok, false);
  for (const field of ["id", "subject", "scopes", "reference", "issuedAt", "expiresAt", "status", "revokedAt"]) {
    const incomplete = roundTrip(v.deckEditGrant);
    delete incomplete[field];
    for (const build of grantBuilders) {
      assert.throws(() => build(incomplete, { now }), /invalid grant/, `missing ${field}`);
    }
  }
  const unknownScopeGrant = { ...roundTrip(v.deckEditGrant), scopes: ["job.fly"] };
  for (const build of grantBuilders) {
    assert.throws(() => build(unknownScopeGrant, { now }), /unknown scope/);
  }
  const secretGrant = { ...roundTrip(v.deckEditGrant), token: "[REDACTED]" };
  assert.throws(() => createGrantIssueMessage(secretGrant, { now }), /invalid grant/);
  // State-independent shape: both active and revoked shapes pass, but each
  // builder only publishes its own state.
  const revokedGrant = { ...roundTrip(v.deckEditGrant), status: "revoked", revokedAt: NOW + 1_000 };
  assert.deepEqual(validateGrantShape(roundTrip(v.deckEditGrant)), { ok: true, errors: [] });
  assert.deepEqual(validateGrantShape(revokedGrant), { ok: true, errors: [] });
  assert.throws(() => createGrantIssueMessage(revokedGrant, { now }), /invalid grant/);
  assert.throws(() => createGrantRenewMessage(revokedGrant, { now }), /invalid grant/);
  assert.equal(createGrantRevokeMessage(revokedGrant, { now }).type, "grant.revoke");
  assert.throws(() => createGrantRevokeMessage(roundTrip(v.deckEditGrant), { now }), /invalid grant/);

  // Grant transition builders (renewGrant/revokeGrant) reject malformed
  // inputs instead of returning incomplete grants: missing fields, unknown
  // scopes, non-objects and already-revoked grants all throw, and valid
  // transitions return grants that pass validateGrantShape.
  assert.throws(
    () => renewGrant({ expiresAt: NOW + 7_200_000 }, { expiresAt: NOW + 7_200_000, now }),
    /invalid grant renewal/,
  );
  assert.throws(() => revokeGrant({}, { now }), /invalid grant revocation/);
  assert.throws(() => revokeGrant(null, { now }), /invalid grant revocation/);
  assert.throws(() => renewGrant(null, { expiresAt: NOW + 7_200_000, now }), /invalid grant renewal/);
  for (const field of ["id", "subject", "scopes", "reference", "issuedAt", "expiresAt", "status", "revokedAt"]) {
    const incomplete = roundTrip(v.deckEditGrant);
    delete incomplete[field];
    assert.throws(
      () => renewGrant(incomplete, { expiresAt: NOW + 7_200_000, now }),
      /invalid grant renewal/,
      `renew missing ${field}`,
    );
    assert.throws(() => revokeGrant(incomplete, { now }), /invalid grant revocation/, `revoke missing ${field}`);
  }
  assert.throws(() => renewGrant(unknownScopeGrant, { expiresAt: NOW + 7_200_000, now }), /unknown scope/);
  assert.throws(() => revokeGrant(unknownScopeGrant, { now }), /unknown scope/);
  assert.throws(
    () => renewGrant(revokedGrant, { expiresAt: NOW + 7_200_000, now }),
    /cannot renew a revoked grant/,
  );
  assert.throws(() => revokeGrant(revokedGrant, { now }), /cannot revoke a revoked grant/);
  assert.deepEqual(
    validateGrantShape(renewGrant(roundTrip(v.deckEditGrant), { expiresAt: NOW + 7_200_000, now })),
    { ok: true, errors: [] },
  );
  assert.deepEqual(validateGrantShape(revokeGrant(roundTrip(v.deckEditGrant), { now })), { ok: true, errors: [] });

  // Stale event shapes fail: missing seq/fencing token, pre-v1 bare status, bad terminal status.
  const stale = roundTrip(v.events[2]);
  delete stale.seq;
  assert.equal(validateEvent(stale).ok, false);
  assert.equal(validateEvent({ status: "completed" }).ok, false);
  assert.equal(validateEvent({ ...roundTrip(v.events[0]), contractVersion: "0.1.0" }).ok, false);
  const badTerminal = roundTrip(v.events[4]);
  badTerminal.payload = { ...badTerminal.payload, status: "done" };
  assert.equal(validateEvent(badTerminal).ok, false);
  assert.throws(() => assertLeaseFenceCurrent(roundTrip(v.leaseFence), 6, { now }), /stale/);

  // Dealer attempts are bound to the current lease fence: a stale
  // fencingToken, or any leaseId/jobId/nodeId mismatch against the current
  // lease, fails validation even when submit and completion match each
  // other, and the builders throw instead of publishing the stale pair.
  const currentLease = roundTrip(v.leaseFence);
  const attemptSubmit = roundTrip(v.dealerAttemptSubmit);
  const attemptCompletion = roundTrip(v.dealerAttemptCompletion);
  const staleSubmit = { ...attemptSubmit, leaseId: "lease-stale", fencingToken: 6 };
  const staleCompletion = { ...attemptCompletion, leaseId: "lease-stale", fencingToken: 6 };
  assert.equal(
    validateAttemptCompletion(staleCompletion, staleSubmit).ok,
    true,
    "matching pair alone is shape-valid without a lease check",
  );
  const stalePair = validateAttemptCompletion(staleCompletion, staleSubmit, { lease: currentLease, now });
  assert.equal(stalePair.ok, false);
  assert.match(stalePair.errors.join("; "), /stale fencing token 6/);
  assert.match(
    validateAttemptSubmit(staleSubmit, { lease: currentLease, now }).errors.join("; "),
    /stale fencing token 6/,
  );
  assert.equal(validateAttemptSubmit({ ...attemptSubmit, fencingToken: 8 }, { lease: currentLease, now }).ok, false);
  assert.equal(
    validateAttemptSubmit({ ...attemptSubmit, leaseId: "lease-other" }, { lease: currentLease, now }).ok,
    false,
  );
  assert.equal(
    validateAttemptSubmit({ ...attemptSubmit, jobId: "job-other" }, { lease: currentLease, now }).ok,
    false,
  );
  assert.equal(
    validateAttemptSubmit({ ...attemptSubmit, nodeId: "node-other" }, { lease: currentLease, now }).ok,
    false,
  );
  assert.equal(
    validateAttemptSubmit(attemptSubmit, { lease: currentLease, now: () => NOW + 999_000_000 }).ok,
    false,
    "expired lease fails",
  );
  assert.throws(() => createAttemptSubmit(staleSubmit, { lease: currentLease, now }), /invalid attempt submit/);
  assert.throws(
    () => createAttemptSubmitMessage(staleSubmit, { lease: currentLease, now }),
    /invalid attempt submit/,
  );
  assert.throws(
    () => createAttemptCompletion(staleCompletion, staleSubmit, { lease: currentLease, now }),
    /invalid attempt completion/,
  );
  assert.throws(
    () => createAttemptCompletionMessage(staleCompletion, { submit: staleSubmit, lease: currentLease, now }),
    /invalid attempt completion/,
  );

  // No reusable secrets: forbidden keys fail validation and appear nowhere in the fixtures.
  const secretJob = roundTrip(v.deckEditJob);
  secretJob.callback = { ...secretJob.callback, token: "sk-live-example" };
  assert.equal(validateJob(secretJob).ok, false);
  const forbiddenKeys = new Set([
    "token",
    "secret",
    "password",
    "authorization",
    "apikey",
    "api_key",
    "credential",
    "credentials",
  ]);
  const walk = (value) => {
    if (Array.isArray(value)) return value.forEach(walk);
    if (value && typeof value === "object") {
      for (const [key, child] of Object.entries(value)) {
        assert.ok(!forbiddenKeys.has(key.toLowerCase()), `secret-bearing key in fixtures: ${key}`);
        walk(child);
      }
    }
  };
  walk(GOLDEN_VECTORS);
  assert.ok(!/sk-live|Bearer\s|password/i.test(JSON.stringify(GOLDEN_VECTORS)));
});

test("SCHEMAS.job lists model, effort and resumeAffinity", () => {
  assert.ok(api.SCHEMAS.job.required.includes("resumeAffinity"));
  assert.ok(api.SCHEMAS.job.optional.includes("model"));
  assert.ok(api.SCHEMAS.job.optional.includes("effort"));
  assert.ok(api.SCHEMAS.job.fields.includes("model"));
  assert.ok(api.SCHEMAS.job.fields.includes("effort"));
  assert.ok(api.SCHEMAS.job.fields.includes("resumeAffinity"));
  // The published descriptor is coherent, not just inclusive: the
  // retired dealerJob field is not listed at all, `fields` is
  // exactly contractVersion + required + optional with no duplicates,
  // and no field is both required and optional — so the closed
  // schema validateJob enforces is the schema SCHEMAS.job publishes.
  assert.equal(api.SCHEMAS.job.optional.includes("dealerJob"), false, "dealerJob is retired");
  assert.equal(api.SCHEMAS.dealerJob, undefined, "no dealerJob schema remains");
  assert.deepEqual(
    api.SCHEMAS.job.fields,
    ["contractVersion", ...api.SCHEMAS.job.required, ...api.SCHEMAS.job.optional],
  );
  assert.equal(new Set(api.SCHEMAS.job.fields).size, api.SCHEMAS.job.fields.length);
  assert.deepEqual(
    api.SCHEMAS.job.required.filter((field) => api.SCHEMAS.job.optional.includes(field)),
    [],
  );
});

test("validateJob rejects an unknown top-level field by name and refuses the retired dealerJob field", () => {
  const typo = validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), effrot: "high" });
  assert.equal(typo.ok, false);
  assert.match(typo.errors.join("; "), /unknown top-level job field: effrot/);
  // dealerJob is retired: Runner no longer reads or retains it, so it
  // is refused by name like any other unknown field.
  const withDealer = {
    ...roundTrip(GOLDEN_VECTORS.deckEditJob),
    clientId: "claude",
    dealerJob: { effort: "high", permissionPolicy: { worktreeWrite: true, outboundMutation: false } },
  };
  assert.equal(validateJob(withDealer).ok, false);
  assert.match(validateJob(withDealer).errors.join("; "), /unknown top-level job field: dealerJob/);
  // The typed constructor enforces the same closed schema by name, so
  // a typo cannot be queued through createJob either.
  assert.throws(
    () => api.createJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), effrot: "high" }),
    /unknown top-level job field: effrot/,
  );
});

test("validateJob rejects effort for a runtime without effort support at admission", () => {
  // Valid effort+model for a named runtime is admitted.
  assert.deepEqual(
    validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), clientId: "codex", model: "gpt-fixture", effort: "high" }),
    { ok: true, errors: [] },
  );
  assert.match(validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), clientId: "codex", effort: "" }).errors.join("; "), /effort must be a non-empty string/);
  assert.match(validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), clientId: "codex", model: 42 }).errors.join("; "), /model must be a non-empty string/);
  // Cursor has no effort flag: refused at submit with a named error.
  const cursorEffort = validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), clientId: "cursor", effort: "high" });
  assert.equal(cursorEffort.ok, false);
  assert.match(cursorEffort.errors.join("; "), /effort/);
  assert.match(cursorEffort.errors.join("; "), /cursor/);
  assert.match(cursorEffort.errors.join("; "), /no effort flag|unsupported/);
  // A value outside the named runtime's list is refused too.
  assert.match(
    validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), clientId: "claude", effort: "ultra" }).errors.join("; "),
    /effort ultra is not valid for claude/,
  );
});

test("validateJob rejects effort when clientId names no launch runtime (aliased clientId)", () => {
  // Regression: an aliased/unknown clientId (e.g. the golden
  // "client-deck-1") must not bypass submit-time support validation.
  // The node maps such a clientId to its own defaultRuntime, which may
  // be Cursor (no effort flag) or may reject the value — so admission
  // cannot determine a supporting runtime and must refuse the effort.
  const aliased = validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), clientId: "client-deck-1", effort: "high" });
  assert.equal(aliased.ok, false);
  assert.match(aliased.errors.join("; "), /effort/);
  assert.match(aliased.errors.join("; "), /client-deck-1/);
  assert.match(aliased.errors.join("; "), /no launch runtime|cannot.*determin|must name a launch runtime|unsupported/);
  // A retired dealerJob effort pin is refused by name, not read.
  const aliasedDealer = validateJob({
    ...roundTrip(GOLDEN_VECTORS.deckEditJob),
    clientId: "client-deck-1",
    dealerJob: { effort: "high" },
  });
  assert.equal(aliasedDealer.ok, false);
  assert.match(aliasedDealer.errors.join("; "), /unknown top-level job field: dealerJob/);
  // Without any effort pin, an aliased clientId remains valid (the node
  // default-runtime mapping for ordinary jobs is unchanged).
  assert.deepEqual(
    validateJob({ ...roundTrip(GOLDEN_VECTORS.deckEditJob), clientId: "client-deck-1" }),
    { ok: true, errors: [] },
  );
});

test("leader grant deckIds: one grant covers the leader deck and listed workers only; legacy deckId normalizes", () => {
  const v = GOLDEN_VECTORS;
  const LEADER_DECK = "7eb62206-f3a3-44d1-99e5-8f40b39be084";
  const PLANNER_DECK = "11111111-2222-4333-8444-555555555555";
  const leaderJobOn = (deckId, suffix) => ({
    ...roundTrip(v.deckEditJob),
    id: `job-leader-personal-${suffix}`,
    idempotencyKey: `idem-leader-personal-${suffix}`,
    owner: { kind: "leader", id: "leader:personal" },
    grantId: "grant-leader-personal-edit-1",
    deckId,
  });

  // One grant provisioned with the leader's own deck first and an
  // owner-approved worker deck second.
  const personalGrant = createLeaderGrant("personal", {
    reference: "grant-ref-leader-personal-edit-1",
    deckIds: [LEADER_DECK, PLANNER_DECK],
    issuedAt: NOW,
    expiresAt: NOW + 3_600_000,
    now,
  });
  assert.equal(personalGrant.id, "grant-leader-personal-edit-1", "grant id is unchanged");
  assert.deepEqual(personalGrant.subject, { kind: "leader", id: "leader:personal" });
  assert.deepEqual(personalGrant.scopes, ["job.edit", "job.readonly"]);
  assert.deepEqual(personalGrant.deckIds, [LEADER_DECK, PLANNER_DECK]);
  assert.equal(personalGrant.deckId, LEADER_DECK, "deckId keeps the leader's own deck for legacy readers");
  assert.deepEqual(validateGrantShape(personalGrant), { ok: true, errors: [] });
  assert.deepEqual(validateGrant(personalGrant, { now }), { ok: true, errors: [] });
  assert.deepEqual(grantDeckIds(personalGrant), [LEADER_DECK, PLANNER_DECK]);

  // Both the leader's own deck and the listed worker deck are admitted
  // under the same grant, retaining the leader identity.
  for (const deckId of [LEADER_DECK, PLANNER_DECK]) {
    const job = leaderJobOn(deckId, deckId);
    assert.deepEqual(validateJobForGrant(job, roundTrip(personalGrant), { now }), { ok: true, errors: [] }, deckId);
    assert.equal(job.owner.id, "leader:personal");
  }

  // Changing only the job deck to an unlisted deck is denied: the binding
  // comes from the grant (trusted provisioning), never from the job.
  const unlisted = validateJobForGrant(leaderJobOn("unlisted", "unlisted"), roundTrip(personalGrant), { now });
  assert.equal(unlisted.ok, false);
  assert.match(unlisted.errors.join("; "), /job\.deckId must match the deck bound to the grant/);

  // Legacy provisioning with a single deckId normalizes to a singleton
  // deckIds list and keeps the old behavior exactly.
  const legacyGrant = createLeaderGrant("personal", {
    reference: "grant-ref-leader-personal-edit-1",
    deckId: LEADER_DECK,
    issuedAt: NOW,
    expiresAt: NOW + 3_600_000,
    now,
  });
  assert.deepEqual(legacyGrant.deckIds, [LEADER_DECK]);
  assert.equal(legacyGrant.deckId, LEADER_DECK);
  assert.deepEqual(grantDeckIds(legacyGrant), [LEADER_DECK]);
  assert.equal(validateJobForGrant(leaderJobOn(LEADER_DECK, "legacy-leader"), roundTrip(legacyGrant), { now }).ok, true);
  assert.equal(
    validateJobForGrant(leaderJobOn(PLANNER_DECK, "legacy-planner"), roundTrip(legacyGrant), { now }).ok,
    false,
    "legacy grant denies the worker deck it does not list",
  );

  // A hand-built legacy grant (deckId only, no deckIds) validates and
  // normalizes the same way; a deckIds-only grant validates too.
  const legacyShape = roundTrip(personalGrant);
  delete legacyShape.deckIds;
  legacyShape.deckId = LEADER_DECK;
  assert.deepEqual(validateGrantShape(legacyShape), { ok: true, errors: [] });
  assert.equal(validateJobForGrant(leaderJobOn(LEADER_DECK, "shape-leader"), legacyShape, { now }).ok, true);
  assert.equal(validateJobForGrant(leaderJobOn(PLANNER_DECK, "shape-planner"), legacyShape, { now }).ok, false);
  const deckIdsOnly = roundTrip(personalGrant);
  delete deckIdsOnly.deckId;
  assert.deepEqual(validateGrantShape(deckIdsOnly), { ok: true, errors: [] });
  assert.equal(validateJobForGrant(leaderJobOn(PLANNER_DECK, "ids-planner"), deckIdsOnly, { now }).ok, true);
  assert.equal(validateJobForGrant(leaderJobOn("unlisted", "ids-unlisted"), deckIdsOnly, { now }).ok, false);
  assert.deepEqual(grantDeckIds({}), []);
  assert.deepEqual(grantDeckIds(null), []);

  // Provisioning fails closed without a usable trusted deck list.
  assert.throws(
    () => createLeaderGrant("personal", { reference: "ref-1", now }),
    /invalid leader grant: deckId must be/,
    "neither deckId nor deckIds fails closed",
  );
  assert.throws(
    () => createLeaderGrant("personal", { reference: "ref-1", deckIds: [], now }),
    /invalid leader grant: deckIds must be/,
  );
  assert.throws(
    () => createLeaderGrant("personal", { reference: "ref-1", deckIds: ["leader", ""], now }),
    /invalid leader grant: deckIds must be/,
    "empty deck entries fail closed",
  );
  assert.throws(
    () => createLeaderGrant("personal", { reference: "ref-1", deckIds: "leader", now }),
    /invalid leader grant: deckIds must be/,
    "a bare string is not a deck list",
  );
  assert.throws(
    () => createLeaderGrant("personal", { reference: "ref-1", deckId: "", deckIds: ["leader"], now }),
    /invalid leader grant: deckId must be/,
    "an explicitly empty deckId fails even with deckIds present",
  );
  assert.equal(validateGrantShape({ ...roundTrip(personalGrant), deckIds: [] }).ok, false);
  assert.equal(validateGrantShape({ ...roundTrip(personalGrant), deckIds: ["leader", ""] }).ok, false);
  const leaderUnbound = roundTrip(personalGrant);
  delete leaderUnbound.deckId;
  delete leaderUnbound.deckIds;
  assert.equal(validateGrantShape(leaderUnbound).ok, false, "leader grant without any deck binding fails");
  // deckIds remains optional-but-validated on ordinary grants.
  assert.deepEqual(
    validateGrantShape({ ...roundTrip(v.deckEditGrant), deckIds: ["deck-a", "deck-b"] }),
    { ok: true, errors: [] },
  );
  assert.equal(validateGrantShape({ ...roundTrip(v.deckEditGrant), deckIds: [] }).ok, false);

  // Reference, owner, scope and revocation checks are intact: renewing
  // keeps the deck list, revoking denies every listed deck.
  const renewed = renewGrant(roundTrip(personalGrant), { expiresAt: NOW + 7_200_000, now });
  assert.deepEqual(renewed.deckIds, [LEADER_DECK, PLANNER_DECK]);
  assert.equal(validateJobForGrant(leaderJobOn(PLANNER_DECK, "renewed"), renewed, { now }).ok, true);
  const revoked = revokeGrant(roundTrip(personalGrant), { now });
  assert.deepEqual(validateGrantShape(revoked), { ok: true, errors: [] });
  assert.equal(validateGrant(revoked, { now }).ok, false);
  assert.equal(validateJobForGrant(leaderJobOn(LEADER_DECK, "revoked"), revoked, { now }).ok, false);
  assert.equal(validateJobForGrant(leaderJobOn("planner", "revoked-worker"), revoked, { now }).ok, false);
});

test("legacy job limits are optional and discarded", async () => {
  const { createJob, GOLDEN_VECTORS } = await import("../src/protocol.js");
  const job = structuredClone(GOLDEN_VECTORS.deckEditJob);
  job.weight = "legacy";
  job.constraints.maxDurationMs = -1;
  const clean = createJob(job);
  assert.equal("weight" in clean, false);
  assert.equal("maxDurationMs" in clean.constraints, false);
  assert.deepEqual(createJob(clean), clean);
});
