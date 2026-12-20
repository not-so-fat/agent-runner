// Focused v1 contract checks for @not-so-fat/agent-runner/protocol.
//
// Three deterministic cases, doubles and virtual time only, no live service
// calls: (1) Deck readonly/edit jobs and Dealer attempt submit/completion
// golden vectors round-trip through the public exports, (2) lifecycle
// fixtures cover queued (with reason), running, completed, failed, canceled
// and lost, with sequenced cursor replay, (3) boundary validation rejects
// unknown contract major, absent scope, stale event shape and secret-bearing
// payloads.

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
  validateCapacity,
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
  createAttemptSubmitMessage,
  createAttemptCompletionMessage,
  createGrantIssueMessage,
  createGrantRenewMessage,
  createGrantRevokeMessage,
  createClaim,
  renewGrant,
  revokeGrant,
  createCursor,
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
  assert.deepEqual(validateCapacity(roundTrip(v.nodeEnrol.capacity)), { ok: true, errors: [] });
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
  // A claim whose weight exceeds the node's available capacity is rejected.
  const smallNode = { ...roundTrip(v.nodeEnrol), capacity: { totalWeight: 10, availableWeight: 2 } };
  assert.throws(
    () =>
      createClaim(
        { claimId: "claim-too-big", nodeId: v.nodeEnrol.nodeId, jobId: v.deckEditJob.id, weight: 3, lease: roundTrip(v.leaseFence) },
        { job: roundTrip(v.deckEditJob), node: smallNode, now },
      ),
    /capacity/,
  );
  assert.equal(createEnrolMessage(roundTrip(v.nodeEnrol), { now }).type, "node.enrol");
  assert.equal(createHeartbeatMessage(roundTrip(v.nodeHeartbeat), { now }).type, "node.heartbeat");
  assert.equal(createClaimMessage(roundTrip(v.claim), { now }).type, "node.claim");

  // Dealer attempt submit -> completion, bound by the same lease fence.
  assert.deepEqual(validateAttemptSubmit(roundTrip(v.dealerAttemptSubmit)), { ok: true, errors: [] });
  assert.deepEqual(
    validateAttemptCompletion(roundTrip(v.dealerAttemptCompletion), roundTrip(v.dealerAttemptSubmit)),
    { ok: true, errors: [] },
  );
  const mismatched = { ...roundTrip(v.dealerAttemptCompletion), fencingToken: 99 };
  assert.equal(validateAttemptCompletion(mismatched, roundTrip(v.dealerAttemptSubmit)).ok, false);
  assert.equal(createAttemptSubmitMessage(roundTrip(v.dealerAttemptSubmit), { now }).type, "attempt.submit");
  assert.equal(
    createAttemptCompletionMessage(roundTrip(v.dealerAttemptCompletion), { now }).type,
    "attempt.complete",
  );

  // Grant issue / renew / revoke lifecycle on virtual time.
  assert.deepEqual(validateGrant(roundTrip(v.deckEditGrant), { now }), { ok: true, errors: [] });
  assert.equal(validateGrantForScope(roundTrip(v.deckEditGrant), "job.edit", { now }).ok, true);
  assert.equal(createGrantIssueMessage(roundTrip(v.deckEditGrant), { now }).type, "grant.issue");
  const renewed = renewGrant(roundTrip(v.deckEditGrant), { expiresAt: NOW + 7_200_000, now });
  assert.equal(renewed.expiresAt, NOW + 7_200_000);
  assert.equal(validateGrant(renewed, { now }).ok, true);
  assert.equal(createGrantRenewMessage(renewed, { now }).type, "grant.renew");
  const revoked = revokeGrant(roundTrip(v.deckEditGrant), { reason: "rotated", now });
  assert.equal(revoked.status, "revoked");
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
