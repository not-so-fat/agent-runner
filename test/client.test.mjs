// Focused checks for the shared submit library, CLI and leader MCP tools.
//
// Three deterministic cases, doubles and virtual time only, no live service
// calls: (1) CLI and MCP submit the same golden fixture to one job (queued
// reason + run ID printed), resume event reading from the last cursor, and
// wait blocks on the streamed terminal event without polling status,
// (2) cancellation surfaces the terminal result, an unavailable resume
// node maps to a typed error (CLI exits nonzero), credential-free
// clients and envelopes are rejected, and no credential appears in any
// output, (3) status/list/capacity/drain plus the Dealer stream and
// completion primitives share one transport, with owner-authentication
// (list shows only the authenticated owner's jobs) and opaque-wakeTarget
// boundaries.

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import * as api from "../src/index.js";
import { seedDeckKey } from "./seed-deck-key.mjs";
import * as clientModule from "../src/client.js";
import * as fixtureModule from "../src/fixture.js";
import * as mcpModule from "../src/mcp.js";

const NOW = 1_700_000_000_000;
const now = () => NOW;
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const BIN = join(root, "bin", "agent-runner.js");

const {
  GOLDEN_VECTORS: v,
  createSubmitClient,
  createFixtureTransport,
  createMcpHandler,
  OwnerAuthError,
  ResumeUnavailableError,
  createCursor,
  encodeCursor,
  parseCursor,
  createLeaderGrant,
} = api;

const clone = (value) => structuredClone(value);

function runCli(args, { env = {}, input } = {}) {
  return spawnSync(process.execPath, [BIN, ...args], {
    cwd: root,
    encoding: "utf8",
    env: { ...process.env, ...env },
    input,
    timeout: 10_000,
  });
}

function editClient(transport, options = {}) {
  return createSubmitClient({ transport, now, grant: clone(v.deckEditGrant), ...options });
}

function readonlyClient(transport, options = {}) {
  return createSubmitClient({ transport, now, grant: clone(v.deckReadonlyGrant), ...options });
}

// A golden internal job as a v2 caller job: runtime clientId, deck UUID,
// workspace {path}, wakeTarget from the callback ref, resumeSessionId
// from the resume affinity. Retired v1 fields are dropped.
function goldenV2(job) {
  return {
    contractVersion: "2.0.0",
    id: job.id,
    clientId: job.clientId === "client-deck-1" ? "claude" : job.clientId,
    mode: job.mode,
    deckId: job.deckId.replace(/^deck-/, ""),
    workspace: { path: job.workspace.path },
    prompt: job.prompt,
    ...(job.model !== undefined ? { model: job.model } : {}),
    ...(job.effort !== undefined ? { effort: job.effort } : {}),
    wakeTarget: job.wakeTarget,
    ...(job.resumeSessionId ? { resumeSessionId: job.resumeSessionId } : {}),
  };
}

function customJob(overrides = {}) {
  return goldenV2({
    ...clone(v.deckReadonlyJob),
    id: "job-custom-1",
    ...overrides,
  });
}

const flush = async (turns = 4) => {
  for (let i = 0; i < turns; i += 1) {
    // eslint-disable-next-line no-await-in-loop
    await new Promise((resolve) => setImmediate(resolve));
  }
};

const cursorAfter = (jobId, afterSeq) => encodeCursor(createCursor({ jobId, afterSeq }));

test("CLI and MCP submit the same fixture to one job; wait blocks without polling", async () => {
  // Main entry and subpaths expose the same implementations.
  assert.equal(api.createSubmitClient, clientModule.createSubmitClient);
  assert.equal(api.createFixtureTransport, fixtureModule.createFixtureTransport);
  assert.equal(api.createMcpHandler, mcpModule.createMcpHandler);

  // Library: submit the golden edit fixture; re-submit dedupes to one job.
  const fx = createFixtureTransport({ now });
  const client = editClient(fx);
  const submitted = await client.submit(goldenV2(v.deckEditJob), { wakeTarget: "wake-leader-1" });
  assert.equal(submitted.runId, "job-deck-edit-1");
  assert.equal(submitted.jobId, "job-deck-edit-1");
  assert.equal(submitted.status, "queued");
  assert.equal(submitted.reason, "waiting: queued for an eligible node");
  assert.equal(submitted.seq, 1);
  assert.equal(submitted.wakeTarget, "wake-leader-1");
  assert.deepEqual(parseCursor(submitted.cursor), {
    contractVersion: "1.0.0",
    jobId: "job-deck-edit-1",
    afterSeq: 1,
  });
  const again = await client.submit(goldenV2(v.deckEditJob));
  assert.equal(again.runId, submitted.runId);
  assert.equal(fx.jobCount, 1, "same fixture submits to one job");

  // Resume event reading from the last cursor.
  const resumed = await client.resume(submitted.runId, { cursor: submitted.cursor });
  assert.deepEqual(resumed.events.map((e) => e.seq), [2, 3, 4, 5]);
  assert.equal(parseCursor(resumed.cursor).afterSeq, 5);
  assert.equal(resumed.status.status, "completed");
  client.close();

  // MCP: the same fixture lands on the same run, with the same cursor flow.
  const mcpFx = createFixtureTransport({ now });
  const mcpClient = editClient(mcpFx);
  const handler = createMcpHandler({ client: mcpClient });
  const initialized = await handler.handle({
    jsonrpc: "2.0", id: 1, method: "initialize", params: {},
  });
  assert.equal(initialized.result.serverInfo.name, "agent-runner");
  const listed = await handler.handle({ jsonrpc: "2.0", id: 2, method: "tools/list" });
  assert.deepEqual(
    listed.result.tools.map((t) => t.name).sort(),
    [
      "cancel_job", "dealer_complete", "dealer_stream", "drain_jobs", "fleet_health_events",
      "fleet_snapshot", "job_capacity", "job_status", "list_jobs", "resume_job",
      "retarget_job_callback", "submit_job",
      "transfer_job", "wait_job",
    ],
  );
  const mcpSubmit = await handler.handle({
    jsonrpc: "2.0", id: 3, method: "tools/call",
    params: { name: "submit_job", arguments: { job: goldenV2(v.deckEditJob) } },
  });
  assert.equal(mcpSubmit.result.isError, false);
  assert.equal(mcpSubmit.result.structuredContent.runId, submitted.runId);
  assert.equal(mcpSubmit.result.structuredContent.reason, "waiting: queued for an eligible node");
  assert.match(mcpSubmit.result.content[0].text, /job-deck-edit-1/);
  // job_status with a cursor must describe one coherent post-resume
  // state: this is the first resume-triggering call on mcpFx (job still
  // queued at seq 1); resume releases the pending events and completes
  // the job, so snapshot status/seq/reason, events and cursor must agree
  // (not the stale queued snapshot merged over terminal events).
  const mcpStatus = await handler.handle({
    jsonrpc: "2.0", id: 35, method: "tools/call",
    params: {
      name: "job_status",
      arguments: { jobId: submitted.runId, cursor: mcpSubmit.result.structuredContent.cursor },
    },
  });
  assert.equal(mcpStatus.result.isError, false);
  const mcpSnapshot = mcpStatus.result.structuredContent;
  assert.deepEqual(mcpSnapshot.events.map((e) => e.seq), [2, 3, 4, 5]);
  assert.equal(mcpSnapshot.status, "completed");
  assert.equal(mcpSnapshot.seq, 5);
  assert.equal(mcpSnapshot.reason, null);
  assert.equal(parseCursor(mcpSnapshot.cursor).afterSeq, 5);
  assert.equal(mcpSnapshot.events.at(-1).kind, "terminal");
  assert.equal(mcpSnapshot.events.at(-1).payload.status, "completed");
  const mcpResume = await handler.handle({
    jsonrpc: "2.0", id: 4, method: "tools/call",
    params: {
      name: "resume_job",
      arguments: { jobId: submitted.runId, cursor: mcpSubmit.result.structuredContent.cursor },
    },
  });
  assert.deepEqual(mcpResume.result.structuredContent.events.map((e) => e.seq), [2, 3, 4, 5]);
  const mcpWait = await handler.handle({
    jsonrpc: "2.0", id: 5, method: "tools/call",
    params: { name: "wait_job", arguments: { jobId: submitted.runId } },
  });
  assert.equal(mcpWait.result.structuredContent.status, "completed");
  assert.equal(mcpFx.jobCount, 1);
  const terminalCursor = mcpResume.result.structuredContent.cursor;
  const before = mcpFx.sent.length;
  for (const name of ["wait_job", "dealer_stream"]) {
    const reply = await handler.handle({
      jsonrpc: "2.0", id: 6, method: "tools/call",
      params: { name, arguments: { jobId: submitted.runId, cursor: terminalCursor } },
    });
    const result = reply.result.structuredContent;
    assert.equal(result.cursor, terminalCursor);
    if (name === "wait_job") assert.equal(result.status, "completed");
    else {
      assert.deepEqual(result.events, []);
      assert.equal(result.terminal.seq, 5);
    }
  }
  assert.deepEqual(mcpFx.sent.slice(before).map((m) => m.type), Array(2).fill(api.SUBMIT_TYPES.EVENTS_READ));
  mcpClient.close();

  // The spawned `mcp` stdio server submits the same fixture to the same run.
  const stdioRequest = `${JSON.stringify({
    jsonrpc: "2.0", id: 1, method: "tools/call",
    params: { name: "submit_job", arguments: { job: goldenV2(v.deckEditJob) } },
  })}\n`;
  const cliMcp = runCli(["mcp", "--fixture"], { input: stdioRequest });
  assert.equal(cliMcp.status, 0, cliMcp.stderr);
  const stdioResponse = JSON.parse(cliMcp.stdout.trim().split("\n")[0]);
  assert.equal(stdioResponse.result.structuredContent.runId, submitted.runId);
  assert.equal(stdioResponse.result.structuredContent.reason, "waiting: queued for an eligible node");

  // CLI: separate processes over the fixture transport print the same run.
  const cliSubmit = runCli(["submit", "--fixture"]);
  assert.equal(cliSubmit.status, 0, cliSubmit.stderr);
  const cliAck = JSON.parse(cliSubmit.stdout.trim().split("\n")[0]);
  assert.equal(cliAck.runId, "job-deck-edit-1");
  assert.equal(cliAck.status, "queued");
  assert.equal(cliAck.reason, "waiting: queued for an eligible node");

  const cliResume = runCli(["resume", cliAck.runId, "--cursor", cliAck.cursor, "--fixture"]);
  assert.equal(cliResume.status, 0, cliResume.stderr);
  const resumeLines = cliResume.stdout.trim().split("\n").map((l) => JSON.parse(l));
  assert.deepEqual(
    resumeLines.filter((l) => l.kind).map((l) => l.seq),
    [2, 3, 4, 5],
    "CLI resume prints events after the last cursor",
  );
  assert.equal(parseCursor(resumeLines.at(-1).cursor).afterSeq, 5);

  // CLI status --cursor in a fresh process: resume releases the pending
  // events and completes the job, so the printed snapshot, events,
  // sequence and cursor must describe one coherent state.
  const cliStatus = runCli(["status", cliAck.runId, "--cursor", cliAck.cursor, "--fixture"]);
  assert.equal(cliStatus.status, 0, cliStatus.stderr);
  const cliSnapshot = JSON.parse(cliStatus.stdout.trim().split("\n")[0]);
  assert.deepEqual(cliSnapshot.events.map((e) => e.seq), [2, 3, 4, 5]);
  assert.equal(cliSnapshot.status, "completed");
  assert.equal(cliSnapshot.seq, 5);
  assert.equal(cliSnapshot.reason, null);
  assert.equal(parseCursor(cliSnapshot.cursor).afterSeq, 5);
  assert.equal(cliSnapshot.events.at(-1).kind, "terminal");
  assert.equal(cliSnapshot.events.at(-1).payload.status, "completed");

  const cliWait = runCli(["wait", cliAck.runId, "--fixture"]);
  assert.equal(cliWait.status, 0, cliWait.stderr);
  assert.match(cliWait.stdout, /"reason":"waiting: queued for an eligible node"/);
  assert.match(cliWait.stdout, /"terminal":true/);
  assert.match(cliWait.stdout, /"status":"completed"/);

  // wait blocks until the terminal event streams in — and never polls status.
  const holdFx = createFixtureTransport({ now, holdTerminal: true });
  const holdClient = editClient(holdFx);
  let settled = false;
  const seenSeqs = [];
  const waiting = holdClient
    .wait(v.deckEditJob.id, { onEvent: (e) => seenSeqs.push(e.seq) })
    .then((result) => {
      settled = true;
      return result;
    });
  await flush();
  assert.equal(settled, false, "wait is blocked before the terminal event");
  assert.deepEqual(seenSeqs, [1, 2, 3, 4]);
  assert.equal(
    holdFx.sent.filter((m) => m.type === "job.status").length,
    0,
    "wait issued no status polls",
  );
  assert.equal(holdFx.sent.filter((m) => m.type === "events.read").length, 1);
  holdFx.release(v.deckEditJob.id);
  const terminal = await waiting;
  assert.equal(settled, true);
  assert.equal(terminal.status, "completed");
  assert.equal(terminal.runId, "job-deck-edit-1");
  assert.deepEqual(seenSeqs, [1, 2, 3, 4, 5]);
  assert.equal(holdFx.sent.filter((m) => m.type === "job.status").length, 0);
  holdClient.close();
});

test("cancellation surfaces the terminal result; unavailable resume node is a typed error and CLI exits nonzero without leaking the credential", async () => {
  const sentinel = "sentinel-token-do-not-print";

  // Library cancellation resolves with the terminal result, not just an ack.
  const fx = createFixtureTransport({ now });
  const client = readonlyClient(fx);
  const ack = await client.submit(customJob());
  assert.equal(ack.status, "queued");
  const canceled = await client.cancel(ack.runId);
  assert.equal(canceled.status, "canceled");
  assert.equal(canceled.runId, "job-custom-1");
  assert.equal(canceled.reason, "canceled by owner");
  assert.equal(canceled.event.kind, "terminal");
  assert.equal(canceled.seq, 2);
  assert.equal(parseCursor(canceled.cursor).afterSeq, 2);
  assert.equal((await client.status(ack.runId)).status, "canceled");
  assert.equal((await client.wait(ack.runId)).status, "canceled");
  client.close();

  // Unavailable resume node maps to the typed error at the library boundary.
  const downFx = createFixtureTransport({ now, availableResumeNodes: [] });
  const downClient = editClient(downFx);
  const cursor = cursorAfter(v.deckEditJob.id, 1);
  await assert.rejects(
    downClient.resume(v.deckEditJob.id, { cursor }),
    (error) => {
      assert.ok(error instanceof ResumeUnavailableError);
      assert.equal(error.code, "resume_node_unavailable");
      assert.equal(error.jobId, v.deckEditJob.id);
      assert.ok(!error.message.includes(v.deckEditGrant.reference));
      return true;
    },
  );
  downClient.close();

  // A wrong credential is an OwnerAuthError and never echoes the credential.
  const badFx = createFixtureTransport({ now });
  const badClient = createSubmitClient({
    transport: badFx,
    now,
    ownerId: "owner-deck-1",
    grantId: "grant-deck-edit-1",
    authReference: sentinel,
  });
  await assert.rejects(badClient.submit(goldenV2(v.deckEditJob)), (error) => {
    assert.ok(error instanceof OwnerAuthError);
    assert.equal(error.code, "owner_unauthorized");
    assert.ok(!error.message.includes(sentinel));
    return true;
  });
  badClient.close();

  for (const mode of ["response", "throw", "reject", "string"]) {
    const echo = createSubmitClient({
      ownerId: "owner-deck-1", grantId: "grant-deck-edit-1", authReference: sentinel, now,
      send({ id, payload }) {
        const message = `bad credential ${payload.auth.reference} token=secret-extra`;
        if (mode === "throw") throw new Error(message);
        if (mode === "reject") return Promise.reject(new Error(message));
        const error = mode === "string" ? message : { code: "owner_unauthorized", message };
        echo.client.handleMessage({ payload: { replyTo: id, error } });
      },
    });
    await assert.rejects(echo.status(v.deckEditJob.id), (error) => {
      if (mode === "response") assert.ok(error instanceof OwnerAuthError);
      assert.ok(![sentinel, "secret-extra"].some((secret) => (error.stack + JSON.stringify(error)).includes(secret)));
      return true;
    });
    const reply = await createMcpHandler({ client: echo }).handle({
      jsonrpc: "2.0", id: 1, method: "tools/call",
      params: { name: "job_status", arguments: { jobId: v.deckEditJob.id } },
    });
    assert.equal(reply.result.isError, true);
    assert.ok(![sentinel, "secret-extra"].some((secret) => JSON.stringify(reply).includes(secret)));
    echo.close();
  }

  // Credential-free clients (ownerId alone, grantId alone, reference
  // alone) fail locally as OwnerAuthError on every typed operation and
  // send nothing to the transport — a known ownerId cannot impersonate.
  const bareFx = createFixtureTransport({ now });
  const bareClient = createSubmitClient({ transport: bareFx, now, ownerId: "owner-deck-1" });
  const sentBeforeBare = bareFx.sent.length;
  const completionFields = {
    attemptId: "attempt-bare-1",
    jobId: v.deckEditJob.id,
    nodeId: "node-dealer-1",
    leaseId: "lease-bare-1",
    fencingToken: 1,
    status: "completed",
    exitCode: 0,
    artifactRefs: [],
  };
  for (const attempt of [
    () => bareClient.status(v.deckEditJob.id),
    () => bareClient.list(),
    () => bareClient.submit(goldenV2(v.deckEditJob)),
    () => bareClient.cancel(v.deckEditJob.id),
    () => bareClient.resume(v.deckEditJob.id),
    () => bareClient.capacity(),
    () => bareClient.drain(),
    () => bareClient.wait(v.deckEditJob.id),
    () => bareClient.stream(v.deckEditJob.id),
    () => bareClient.completeAttempt(completionFields),
  ]) {
    // eslint-disable-next-line no-await-in-loop
    await assert.rejects(attempt(), OwnerAuthError);
  }
  assert.equal(bareFx.sent.length, sentBeforeBare, "credential-free client sent nothing");
  bareClient.close();

  for (const options of [
    { ownerId: "owner-deck-1", grantId: "grant-deck-edit-1" },
    { ownerId: "owner-deck-1", authReference: v.deckEditGrant.reference },
    { ownerId: "owner-deck-1", grantId: "grant-deck-edit-1", authReference: "" },
  ]) {
    const partial = createSubmitClient({ transport: bareFx, now, ...options });
    // eslint-disable-next-line no-await-in-loop
    await assert.rejects(partial.status(v.deckEditJob.id), OwnerAuthError);
    partial.close();
  }

  // Raw credential-free / partial envelopes are rejected by the fixture
  // itself, without echoing any presented credential.
  const rawClient = new clientModule.Client({ transport: bareFx, now });
  for (const auth of [
    { ownerId: "owner-deck-1" },
    { ownerId: "owner-deck-1", grantId: "grant-deck-edit-1" },
    { ownerId: "owner-deck-1", reference: v.deckEditGrant.reference },
  ]) {
    const resp = await rawClient.request(api.SUBMIT_TYPES.STATUS, {
      jobId: v.deckEditJob.id,
      auth,
    });
    assert.equal(resp.payload.error.code, "owner_unauthorized");
    assert.ok(!resp.payload.error.message.includes(v.deckEditGrant.reference));
  }
  rawClient.close();
  await bareFx.close();

  // CLI: unavailable resume node exits nonzero with the typed code, and the
  // (correct) credential from the environment appears in neither stream.
  const cliDown = runCli(
    ["resume", v.deckEditJob.id, "--cursor", cursor, "--fixture", "--fixture-resume-unavailable"],
    { env: { AGENT_RUNNER_GRANT_REFERENCE: v.deckEditGrant.reference } },
  );
  assert.equal(cliDown.status, 1);
  assert.equal(JSON.parse(cliDown.stderr.trim()).error.code, "resume_node_unavailable");
  assert.ok(!`${cliDown.stdout}\n${cliDown.stderr}`.includes(v.deckEditGrant.reference));

  // CLI: a wrong credential exits nonzero and the sentinel is never printed.
  const cliBad = runCli(["submit", "--fixture"], {
    env: { AGENT_RUNNER_GRANT_REFERENCE: sentinel },
  });
  assert.equal(cliBad.status, 1);
  assert.equal(JSON.parse(cliBad.stderr.trim()).error.code, "owner_unauthorized");
  assert.ok(!`${cliBad.stdout}\n${cliBad.stderr}`.includes(sentinel));
});

test("status/list/capacity/drain and Dealer stream/completion share one transport; owner and wakeTarget boundaries hold", async () => {
  const otherGrant = {
    ...clone(v.deckReadonlyGrant),
    id: "grant-other-1",
    subject: { kind: "deck", id: "owner-other" },
    reference: "grant-ref-other-1",
  };
  const fx = createFixtureTransport({ now, additionalGrants: [otherGrant] });
  const client = editClient(fx);

  // Status of the preloaded fixture job starts queued with its reason.
  const status = await client.status(v.deckEditJob.id);
  assert.equal(status.status, "queued");
  assert.equal(status.reason, "waiting: queued for an eligible node");
  assert.equal(parseCursor(status.cursor).afterSeq, 1);
  assert.deepEqual((await client.list()).map((s) => [s.jobId, s.status]), [
    [v.deckEditJob.id, "queued"],
  ]);

  // Capacity and drain over the same transport.
  const capacity = await client.capacity();
  assert.equal(capacity.nodes[0].nodeId, "node-dealer-1");
  const drained = await client.drain();
  assert.equal(drained.drained, true);
  assert.equal(drained.nodeId, "node-dealer-1");
  assert.deepEqual(drained.runningJobIds, [v.deckEditJob.id]);

  // List isolation: a second owner's job is visible only to that owner,
  // and this owner cannot read it by id either.
  const otherClient = createSubmitClient({ transport: fx, now, grant: clone(otherGrant) });
  const otherJob = customJob({ id: "job-other" });
  await otherClient.submit(otherJob);
  assert.deepEqual(
    (await client.list()).map((s) => s.jobId),
    [v.deckEditJob.id],
    "deck owner list excludes job-other",
  );
  assert.deepEqual(
    (await otherClient.list()).map((s) => [s.jobId, s.status]),
    [["job-other", "queued"]],
    "other owner list contains only its own job",
  );
  await assert.rejects(client.status("job-other"), OwnerAuthError);

  // Idempotency scope: a second owner reusing the golden key gets its
  // own job — the golden record is neither disclosed nor mutated.
  const collideJob = customJob({ id: "job-other-collide" });
  const collide = await otherClient.submit(collideJob, { wakeTarget: "other-wake" });
  assert.equal(collide.jobId, "job-other-collide");
  assert.equal(collide.runId, "job-other-collide");
  assert.equal(collide.wakeTarget, "other-wake");
  const goldenStatus = await client.status(v.deckEditJob.id);
  assert.equal(goldenStatus.wakeTarget, v.deckEditJob.wakeTarget);
  assert.equal(goldenStatus.status, "queued");

  // Same owner through a different grant is a different boundary too:
  // the readonly grant must not dedupe onto (or mutate) the edit job.
  const readonlyAgain = readonlyClient(fx);
  const crossGrantJob = customJob({
    id: "job-deck-cross-grant",
    idempotencyKey: v.deckEditJob.idempotencyKey,
  });
  const crossGrant = await readonlyAgain.submit(crossGrantJob, { wakeTarget: "cross-grant-wake" });
  assert.equal(crossGrant.jobId, "job-deck-cross-grant");
  assert.equal((await client.status(v.deckEditJob.id)).wakeTarget, v.deckEditJob.wakeTarget);
  readonlyAgain.close();

  // A legitimate re-submit by the same owner+grant still dedupes to the
  // one job and may update its own wakeTarget.
  const deduped = await client.submit(goldenV2(v.deckEditJob), { wakeTarget: "wake-leader-1" });
  assert.equal(deduped.runId, v.deckEditJob.id);
  assert.equal(deduped.wakeTarget, "wake-leader-1");
  otherClient.close();

  // Opaque wakeTarget passes through submit and status untouched.
  const roClient = readonlyClient(fx);
  const wakeTarget = { ref: "wake://leader/dealer-1", detail: "opaque-handle" };
  const job = customJob({ id: "job-dealer-1", idempotencyKey: "idem-dealer-1" });
  const ack = await roClient.submit(job, { wakeTarget });
  assert.deepEqual(ack.wakeTarget, wakeTarget);
  assert.deepEqual((await roClient.status(job.id)).wakeTarget, wakeTarget);

  // Dealer completion primitive produces the terminal result; the Dealer
  // stream primitive then replays queued -> terminal for that job.
  const completed = await roClient.completeAttempt({
    attemptId: "attempt-job-dealer-1",
    jobId: job.id,
    nodeId: "node-dealer-1",
    leaseId: "lease-fixture-1",
    fencingToken: 1,
    status: "completed",
    exitCode: 0,
    artifactRefs: ["artifact-dealer-1"],
  });
  assert.equal(completed.status, "completed");
  assert.equal(completed.seq, 2);
  assert.equal(completed.event.kind, "terminal");
  const streamed = await roClient.stream(job.id);
  assert.deepEqual(streamed.events.map((e) => [e.seq, e.kind]), [
    [1, "status"],
    [2, "terminal"],
  ]);
  assert.equal(streamed.terminal.payload.status, "completed");
  assert.equal((await roClient.status(job.id)).status, "completed");

  // The MCP dealer_stream tool reports the same stream; tool schemas carry
  // no credential-bearing fields.
  const handler = createMcpHandler({ client: roClient });
  const dealerStream = await handler.handle({
    jsonrpc: "2.0", id: 9, method: "tools/call",
    params: { name: "dealer_stream", arguments: { jobId: job.id } },
  });
  assert.deepEqual(
    dealerStream.result.structuredContent.events.map((e) => e.seq),
    [1, 2],
  );
  const schemaKeys = new Set();
  const collectKeys = (value) => {
    if (Array.isArray(value)) return value.forEach(collectKeys);
    if (value && typeof value === "object") {
      for (const [key, child] of Object.entries(value)) {
        schemaKeys.add(key);
        collectKeys(child);
      }
    }
    return undefined;
  };
  collectKeys(api.MCP_TOOLS);
  for (const forbidden of ["token", "authReference", "reference", "secret", "password"]) {
    assert.ok(!schemaKeys.has(forbidden), `MCP schema carries credential field: ${forbidden}`);
  }

  // Owner boundaries: no authenticated owner, an expired grant, and an
  // owner/grant subject mismatch all fail as OwnerAuthError, leak-free.
  const anonymous = createSubmitClient({ transport: fx, now });
  await assert.rejects(anonymous.status(v.deckEditJob.id), OwnerAuthError);

  const expiredGrant = { ...clone(v.deckEditGrant), expiresAt: NOW - 1 };
  const expiredClient = createSubmitClient({ transport: fx, now, grant: expiredGrant });
  await assert.rejects(expiredClient.status(v.deckEditJob.id), (error) => {
    assert.ok(error instanceof OwnerAuthError);
    assert.match(error.message, /expired/);
    assert.ok(!error.message.includes(expiredGrant.reference));
    return true;
  });

  const wrongOwner = createSubmitClient({
    transport: fx, now, grant: clone(v.deckEditGrant), ownerId: "owner-other",
  });
  await assert.rejects(wrongOwner.submit(goldenV2(v.deckEditJob)), OwnerAuthError);

  // A cursor minted for another job is rejected before anything is sent.
  const sentBefore = fx.sent.length;
  await assert.rejects(
    client.resume(job.id, { cursor: cursorAfter("job-other", 0) }),
    /cursor/,
  );
  assert.equal(fx.sent.length, sentBefore);

  client.close();
  roClient.close();
});

test("leader grant: configured leader submits as itself to its bound deck; unknown leader and wrong deck cannot reuse its grant", async () => {
  // Provisioning contract: one distinct grant per configured leader,
  // subject leader:<name>, limited to edit and readonly jobs and
  // bound to that leader's provisioned deck from trusted configuration.
  const aliceDeckId = v.deckEditJob.deckId.replace(/^deck-/, "");
  const leaderGrant = createLeaderGrant("alice", {
    reference: "grant-ref-leader-alice-edit-1",
    deckId: aliceDeckId,
    issuedAt: NOW,
    expiresAt: NOW + 3_600_000,
    now,
  });
  assert.equal(leaderGrant.id, "grant-leader-alice-edit-1");
  assert.deepEqual(leaderGrant.subject, { kind: "leader", id: "leader:alice" });
  assert.deepEqual(leaderGrant.scopes, ["job.edit", "job.readonly"]);
  assert.equal(leaderGrant.deckId, aliceDeckId, "grant carries the provisioned deck binding");
  assert.equal(api.leaderOwnerId("alice"), "leader:alice");
  assert.equal(api.leaderGrantId("alice"), "grant-leader-alice-edit-1");
  assert.throws(() => createLeaderGrant("alice"), /invalid leader grant/);
  assert.throws(
    () => createLeaderGrant("alice", { reference: "ref-1", now }),
    /invalid leader grant: deckId must be/,
    "provisioning without a trusted deck binding fails closed",
  );
  assert.throws(() => createLeaderGrant("bad/name", { reference: "ref-1", deckId: aliceDeckId, now }), /invalid leader/);

  // Runner recognition: the provisioned grant is seeded into the fixture
  // transport, which authenticates submits through the same
  // subject/reference/scope check as the golden deck grants.
  const fx = createFixtureTransport({ now, additionalGrants: [leaderGrant] });
  const leaderJob = {
    ...goldenV2(v.deckEditJob),
    id: "job-leader-alice-1",
  };

  // Positive: with its matching grant, the configured leader submits
  // successfully and the accepted job retains the leader identity.
  const leaderClient = createSubmitClient({ transport: fx, now, grant: clone(leaderGrant) });
  const ack = await leaderClient.submit(leaderJob);
  assert.equal(ack.status, "queued");
  assert.equal(ack.runId, leaderJob.id);
  const stored = fx.jobs().find((job) => job.id === leaderJob.id);
  assert.equal(stored.ownerId, "leader:alice", "leader identity is record metadata from the grant");
  assert.equal(stored.owner, undefined, "no owner field on the stored job");
  assert.equal(stored.grantId, leaderGrant.id);
  assert.equal(stored.deckId, aliceDeckId, "leader job targets the existing deck");
  leaderClient.close();

  // Negative: the same valid grant credentials presented by an unknown
  // leader fail owner_unauthorized at the Runner and queue no job.
  const jobsBefore = fx.jobCount;
  const impostor = createSubmitClient({
    transport: fx,
    now,
    ownerId: "leader:mallory",
    grantId: leaderGrant.id,
    authReference: leaderGrant.reference,
  });
  const malloryJob = { ...leaderJob, id: "job-leader-mallory-1" };
  await assert.rejects(impostor.submit(malloryJob), (error) => {
    assert.ok(error instanceof OwnerAuthError);
    assert.equal(error.code, "owner_unauthorized");
    assert.ok(!error.message.includes(leaderGrant.reference));
    return true;
  });
  assert.equal(fx.jobCount, jobsBefore, "unknown leader queued no job");
  assert.equal(fx.jobs().some((job) => job.id === malloryJob.id), false);
  impostor.close();

  // Negative (deck binding): alice's own valid grant aimed at a deck other
  // than her provisioned one is rejected and queues no job — at the typed
  // client (validateJobForGrant), at the Runner authentication path when
  // the client presents only opaque credentials, and at the dispatcher.
  const wrongDeckJob = {
    ...leaderJob,
    id: "job-leader-alice-wrong-deck",
    deckId: "33333333-4444-4555-8666-777777777777",
  };
  const deckClient = createSubmitClient({ transport: fx, now, grant: clone(leaderGrant) });
  await assert.rejects(deckClient.submit(wrongDeckJob), (error) => {
    assert.ok(error instanceof OwnerAuthError);
    assert.match(error.message, /deckId must match the deck bound to the grant/);
    return true;
  });
  deckClient.close();

  const opaqueWrongDeck = createSubmitClient({
    transport: fx,
    now,
    ownerId: "leader:alice",
    grantId: leaderGrant.id,
    authReference: leaderGrant.reference,
  });
  await assert.rejects(opaqueWrongDeck.submit(wrongDeckJob), (error) => {
    assert.ok(error instanceof OwnerAuthError);
    assert.equal(error.code, "owner_unauthorized");
    assert.ok(!error.message.includes(leaderGrant.reference));
    return true;
  });
  opaqueWrongDeck.close();
  assert.equal(fx.jobCount, jobsBefore, "wrong-deck submits queued no job");
  assert.equal(fx.jobs().some((job) => job.id === wrongDeckJob.id), false);

  const dispatcher = api.createJobDispatcher({ path: ":memory:", now });
  seedDeckKey(dispatcher, aliceDeckId);
  try {
    await assert.rejects(
      dispatcher.submit({
        principal: { ownerId: "leader:alice" },
        job: clone(wrongDeckJob),
        grant: clone(leaderGrant),
      }),
      (error) => {
        assert.equal(error.code, "invalid_job");
        assert.match(error.message, /deckId must match the deck bound to the grant/);
        return true;
      },
    );
    const dispatched = await dispatcher.submit({
      principal: { ownerId: "leader:alice" },
      job: { ...clone(leaderJob), id: "job-leader-alice-dispatch" },
      grant: clone(leaderGrant),
    });
    assert.equal(dispatched.status, "queued", "bound-deck job queues at the dispatcher");
  } finally {
    dispatcher.close();
  }
  await fx.close();

  // CLI selection: --owner leader:<name> selects the configured leader's
  // grant (AGENT_RUNNER_LEADERS=<name>:<deckId> trusted configuration), and
  // an unconfigured leader name fails owner_unauthorized without minting a
  // grant from the supplied name. A job aimed at any other deck fails too:
  // the binding comes from configuration, never from the submitted job.
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-leader-"));
  try {
    const jobPath = join(dir, "leader-job.json");
    writeFileSync(jobPath, JSON.stringify(leaderJob));
    const cliReference = "leader-cli-provisioned-reference";
    const cliLeaders = `alice:${aliceDeckId}`;
    const cliOk = runCli(
      ["submit", "--fixture", "--owner", "leader:alice", "--job", jobPath],
      { env: { AGENT_RUNNER_LEADERS: cliLeaders, AGENT_RUNNER_GRANT_REFERENCE: cliReference } },
    );
    assert.equal(cliOk.status, 0, cliOk.stderr);
    const cliAck = JSON.parse(cliOk.stdout.trim().split("\n")[0]);
    assert.equal(cliAck.runId, leaderJob.id);
    assert.equal(cliAck.status, "queued");
    assert.ok(!`${cliOk.stdout}\n${cliOk.stderr}`.includes(cliReference));

    const cliBad = runCli(
      ["submit", "--fixture", "--owner", "leader:mallory", "--job", jobPath],
      { env: { AGENT_RUNNER_LEADERS: cliLeaders, AGENT_RUNNER_GRANT_REFERENCE: cliReference } },
    );
    assert.equal(cliBad.status, 1);
    assert.equal(JSON.parse(cliBad.stderr.trim()).error.code, "owner_unauthorized");
    assert.ok(!`${cliBad.stdout}\n${cliBad.stderr}`.includes(cliReference));

    const wrongDeckPath = join(dir, "leader-wrong-deck-job.json");
    writeFileSync(wrongDeckPath, JSON.stringify(wrongDeckJob));
    const cliWrongDeck = runCli(
      ["submit", "--fixture", "--owner", "leader:alice", "--job", wrongDeckPath],
      { env: { AGENT_RUNNER_LEADERS: cliLeaders, AGENT_RUNNER_GRANT_REFERENCE: cliReference } },
    );
    assert.equal(cliWrongDeck.status, 1);
    assert.equal(JSON.parse(cliWrongDeck.stderr.trim()).error.code, "owner_unauthorized");
    assert.ok(!`${cliWrongDeck.stdout}\n${cliWrongDeck.stderr}`.includes(cliReference));

    // Configuration without the trusted deck binding fails closed instead
    // of falling back to a deck taken from the submitted job.
    const cliUnbound = runCli(
      ["submit", "--fixture", "--owner", "leader:alice", "--job", jobPath],
      { env: { AGENT_RUNNER_LEADERS: "alice", AGENT_RUNNER_GRANT_REFERENCE: cliReference } },
    );
    assert.equal(cliUnbound.status, 1);
    assert.ok(!`${cliUnbound.stdout}\n${cliUnbound.stderr}`.includes(cliReference));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("leader grant deckIds: personal grant admits leader and listed planner worker, denies unlisted; CLI pipes and legacy", async () => {
  // One valid personal grant bound to its own deck first and an
  // owner-approved worker deck second, from trusted configuration.
  const LEADER_DECK = "7eb62206-f3a3-44d1-99e5-8f40b39be084";
  const PLANNER_DECK = "11111111-2222-4333-8444-555555555555";
  const OTHER_DECK = "22222222-3333-4444-8555-666666666666";
  const UNLISTED_DECK = "33333333-4444-4555-8666-777777777777";
  const personalGrant = createLeaderGrant("personal", {
    reference: "grant-ref-leader-personal-edit-1",
    deckIds: [LEADER_DECK, PLANNER_DECK],
    issuedAt: NOW,
    expiresAt: NOW + 3_600_000,
    now,
  });
  assert.equal(personalGrant.id, "grant-leader-personal-edit-1");
  assert.deepEqual(personalGrant.deckIds, [LEADER_DECK, PLANNER_DECK]);
  assert.equal(personalGrant.deckId, LEADER_DECK);

  const fx = createFixtureTransport({ now, additionalGrants: [personalGrant] });
  const personalJobOn = (deckId, suffix) => ({
    ...goldenV2(v.deckEditJob),
    id: `job-leader-personal-${suffix}`,
    deckId,
  });

  // Jobs on the leader's own deck and on the listed worker planner deck
  // both succeed under the same grant and retain leader:personal.
  const client = createSubmitClient({ transport: fx, now, grant: clone(personalGrant) });
  for (const deckId of [LEADER_DECK, PLANNER_DECK]) {
    const job = personalJobOn(deckId, deckId);
    const ack = await client.submit(job);
    assert.equal(ack.status, "queued", deckId);
    assert.equal(ack.runId, job.id);
    const stored = fx.jobs().find((candidate) => candidate.id === job.id);
    assert.equal(stored.ownerId, "leader:personal", "record retains leader:personal");
    assert.equal(stored.owner, undefined, "no owner field on the stored job");
    assert.equal(stored.grantId, personalGrant.id);
    assert.equal(stored.deckId, deckId);
  }
  client.close();

  // Changing only the job deck to an unlisted deck is denied with
  // owner_unauthorized and admits no job — at the typed client, at the
  // Runner authentication path (opaque credentials), and at the dispatcher.
  const jobsBefore = fx.jobCount;
  const unlistedJob = personalJobOn(UNLISTED_DECK, "unlisted");
  const fullClient = createSubmitClient({ transport: fx, now, grant: clone(personalGrant) });
  await assert.rejects(fullClient.submit(unlistedJob), (error) => {
    assert.ok(error instanceof OwnerAuthError);
    assert.equal(error.code, "owner_unauthorized");
    assert.match(error.message, /deckId must match the deck bound to the grant/);
    return true;
  });
  fullClient.close();
  const opaqueClient = createSubmitClient({
    transport: fx,
    now,
    ownerId: "leader:personal",
    grantId: personalGrant.id,
    authReference: personalGrant.reference,
  });
  await assert.rejects(opaqueClient.submit(unlistedJob), (error) => {
    assert.ok(error instanceof OwnerAuthError);
    assert.equal(error.code, "owner_unauthorized");
    assert.ok(!error.message.includes(personalGrant.reference));
    return true;
  });
  opaqueClient.close();
  assert.equal(fx.jobCount, jobsBefore, "unlisted-deck submits queued no job");
  assert.equal(fx.jobs().some((job) => job.id === unlistedJob.id), false);

  const dispatcher = api.createJobDispatcher({ path: ":memory:", now });
  seedDeckKey(dispatcher, [LEADER_DECK, PLANNER_DECK]);
  try {
    const dispatched = await dispatcher.submit({
      principal: { ownerId: "leader:personal" },
      job: { ...personalJobOn(PLANNER_DECK, "dispatch"), id: "job-leader-personal-dispatch" },
      grant: clone(personalGrant),
    });
    assert.equal(dispatched.status, "queued", "listed worker-deck job queues at the dispatcher");
    await assert.rejects(
      dispatcher.submit({
        principal: { ownerId: "leader:personal" },
        job: clone(unlistedJob),
        grant: clone(personalGrant),
      }),
      (error) => {
        assert.equal(error.code, "invalid_job");
        assert.match(error.message, /deckId must match the deck bound to the grant/);
        return true;
      },
    );
  } finally {
    dispatcher.close();
  }
  await fx.close();

  // CLI: comma-separated leaders, pipe-separated decks. The first deck is
  // the leader's own, followed by owner-approved workers; a legacy
  // single-deck entry keeps admitting only that deck.
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-leader-decks-"));
  try {
    const writeJob = (name, job) => {
      const path = join(dir, name);
      writeFileSync(path, JSON.stringify(job));
      return path;
    };
    const leaderPath = writeJob("leader.json", personalJobOn(LEADER_DECK, "cli-leader"));
    const plannerPath = writeJob("planner.json", personalJobOn(PLANNER_DECK, "cli-planner"));
    const unlistedPath = writeJob("unlisted.json", unlistedJob);
    const otherJob = personalJobOn(OTHER_DECK, "cli-other");
    const otherPath = writeJob("other.json", otherJob);
    const cliReference = "leader-cli-provisioned-reference";
    const cliSubmit = (path, leaders, owner = "leader:personal") => runCli(
      ["submit", "--fixture", "--owner", owner, "--job", path],
      { env: { AGENT_RUNNER_LEADERS: leaders, AGENT_RUNNER_GRANT_REFERENCE: cliReference } },
    );

    const multiLeaders = `personal:${LEADER_DECK}|${PLANNER_DECK},other:${OTHER_DECK}`;
    for (const path of [leaderPath, plannerPath]) {
      const ok = cliSubmit(path, multiLeaders);
      assert.equal(ok.status, 0, ok.stderr);
      assert.equal(JSON.parse(ok.stdout.trim().split("\n")[0]).status, "queued");
      assert.ok(!`${ok.stdout}\n${ok.stderr}`.includes(cliReference));
    }
    const otherOk = cliSubmit(otherPath, multiLeaders, "leader:other");
    assert.equal(otherOk.status, 0, otherOk.stderr);
    const cliUnlisted = cliSubmit(unlistedPath, multiLeaders);
    assert.equal(cliUnlisted.status, 1);
    assert.equal(JSON.parse(cliUnlisted.stderr.trim()).error.code, "owner_unauthorized");
    assert.ok(!`${cliUnlisted.stdout}\n${cliUnlisted.stderr}`.includes(cliReference));

    // Legacy single-deck configuration: accepts the leader deck, denies planner.
    const legacyOk = cliSubmit(leaderPath, `personal:${LEADER_DECK}`);
    assert.equal(legacyOk.status, 0, legacyOk.stderr);
    const legacyPlanner = cliSubmit(plannerPath, `personal:${LEADER_DECK}`);
    assert.equal(legacyPlanner.status, 1);
    assert.equal(JSON.parse(legacyPlanner.stderr.trim()).error.code, "owner_unauthorized");
    assert.ok(!`${legacyPlanner.stdout}\n${legacyPlanner.stderr}`.includes(cliReference));

    // Empty deck entries and duplicate leader names fail closed.
    for (const leaders of [`personal:${LEADER_DECK}|`, `personal:${LEADER_DECK}||${PLANNER_DECK}`, `personal:${LEADER_DECK},personal:${PLANNER_DECK}`]) {
      const bad = cliSubmit(leaderPath, leaders);
      assert.equal(bad.status, 1, leaders);
      assert.ok(!`${bad.stdout}\n${bad.stderr}`.includes(cliReference));
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// -- input files (NOT-1456) ---------------------------------------------------

test("input files: stageInputFileBytes + submit over the fixture transport; bad --input-file mapping sends nothing", async () => {
  const { createHash } = await import("node:crypto");
  const fx = createFixtureTransport({ now });
  const sent = [];
  const counting = {
    send(message) { sent.push(message.type); return fx.send(message); },
    onMessage: (h) => fx.onMessage(h),
  };
  const client = editClient(counting);
  const bytes = Buffer.from("client-staged bytes\n");
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  const entry = { path: "a/b.bin", sha256, sizeBytes: bytes.length };
  const job = {
    ...goldenV2(v.deckEditJob),
    id: "job-client-inputs-1",
    workspace: {
      repository: "not-so-fat/agent-runner",
      ref: "b".repeat(40),
      sha: "b".repeat(40),
    },
    placement: { remote: true },
    inputFiles: [entry],
  };

  // Unstaged submit is refused input_file_missing naming the path.
  await assert.rejects(client.submit(job), (error) => error.code === "input_file_missing" && /a\/b\.bin/.test(error.message));

  // Staging then submitting succeeds; the job carries its inputFiles.
  const staged = await client.stageInputFileBytes({ sha256, sizeBytes: bytes.length, data: bytes });
  assert.equal(staged.complete, true);
  const ack = await client.submit(job);
  assert.equal(ack.jobId, "job-client-inputs-1");
  assert.equal(ack.status, "queued");
  assert.ok(sent.includes(api.SUBMIT_TYPES.INPUT_FILE_STAGE), sent.join(","));

  // A wrong --input-file mapping is refused locally before any request.
  const before = sent.length;
  const missingErrors = clientModule.inputFileSpecErrors(job, []);
  assert.ok(missingErrors.some((e) => e.includes("inputFiles")), missingErrors.join("; "));
  const extraErrors = clientModule.inputFileSpecErrors({ ...job, inputFiles: undefined }, [{ path: "a/b.bin", local: "x" }]);
  assert.ok(extraErrors.some((e) => e.includes("inputFiles")), extraErrors.join("; "));
  assert.equal(sent.length, before, "no request was sent for a bad mapping");
  client.close();
});

test("input files: CLI submit --fixture --input-file stages and submits; missing flag fails invalid_job", async () => {
  const { createHash } = await import("node:crypto");
  const dir = mkdtempSync(join(tmpdir(), "agent-runner-client-inputs-"));
  try {
    const bytes = Buffer.from("cli fixture input\n");
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    const entry = { path: "a/b.bin", sha256, sizeBytes: bytes.length };
    const localFile = join(dir, "local.bin");
    writeFileSync(localFile, bytes);
    const jobFile = join(dir, "job.json");
    const job = {
      contractVersion: "2.0.0",
      id: "job-cli-inputs-1",
      clientId: "claude",
      mode: "edit",
      deckId: v.deckEditJob.deckId.replace(/^deck-/, ""),
      workspace: {
        repository: "not-so-fat/agent-runner",
        ref: "b".repeat(40),
        sha: "b".repeat(40),
      },
      prompt: "Read the input file.",
      placement: { remote: true },
      inputFiles: [entry],
    };
    writeFileSync(jobFile, JSON.stringify(job));

    const missing = runCli(["submit", "--fixture", "--job", jobFile]);
    assert.notEqual(missing.status, 0, missing.stdout);
    assert.match(missing.stderr, /invalid_job/);
    assert.match(missing.stderr, /inputFiles/);

    const okRun = runCli(["submit", "--fixture", "--job", jobFile, "--input-file", `a/b.bin=${localFile}`]);
    assert.equal(okRun.status, 0, okRun.stderr);
    assert.match(okRun.stdout, /job-cli-inputs-1/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
