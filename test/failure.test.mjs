// Focused checks for the structured adapter-failure scrub/cap helpers
// (src/failure.js): known secret values of ANY length are redacted, every
// Authorization scheme's credential is redacted, and the retained tail
// never exceeds the byte cap — including when the byte cut lands inside
// a multibyte UTF-8 character.

import { test } from "node:test";
import assert from "node:assert/strict";

import {
  FAILURE_TAIL_MAX_BYTES,
  buildFailure,
  capFailureTail,
  scrubFailureSecrets,
} from "../src/failure.js";

test("known secret values shorter than four characters are redacted", () => {
  // The launch-spec validators accept any non-empty run token / grant
  // reference, so the scrubber must not exempt short values: a legal
  // three-character run token echoed by the adapter is still a secret.
  assert.equal(
    scrubFailureSecrets("leak z9q and abc done", ["z9q", "abc"]),
    "leak [redacted] and [redacted] done",
  );
  assert.equal(
    scrubFailureSecrets("xy x xy", ["xy"]),
    "[redacted] x [redacted]",
  );
  assert.equal(
    scrubFailureSecrets("x marks x", ["x"]),
    "[redacted] marks [redacted]",
  );
  const failure = buildFailure(
    { exitCode: 1, stderrTail: "run-token z9q failed" },
    ["z9q"],
  );
  assert.equal(failure.stderrTail, "run-token [redacted] failed");
  assert.ok(!JSON.stringify(failure).includes("z9q"));
});

test("Authorization credentials are redacted for every scheme, not just Bearer", () => {
  const basic = scrubFailureSecrets("Authorization: Basic c2VjcmV0dmFsdWUxMjM0NTY=");
  assert.equal(basic, "Authorization: [redacted]");
  assert.ok(!basic.includes("c2VjcmV0dmFsdWUxMjM0NTY="));

  assert.equal(
    scrubFailureSecrets("Authorization: Bearer abcdefghij0123456789"),
    "Authorization: [redacted]",
  );
  assert.equal(
    scrubFailureSecrets("Authorization: Token abcdef123456"),
    "Authorization: [redacted]",
  );
  assert.equal(
    scrubFailureSecrets("authorization: basic dXNlcjpwYXNzd29yZA=="),
    "Authorization: [redacted]",
  );
  assert.equal(
    scrubFailureSecrets("Authorization: abcdef123456"),
    "Authorization: [redacted]",
  );
  assert.equal(
    scrubFailureSecrets('Authorization: "Basic abc123456"'),
    "Authorization: [redacted]",
  );

  const digest = scrubFailureSecrets(
    'Authorization: Digest username="alice", response="deadbeefcafe123456"',
  );
  assert.ok(!digest.includes("alice"), `digest username leaked: ${digest}`);
  assert.ok(!digest.includes("deadbeefcafe123456"), `digest response leaked: ${digest}`);
});

test("failure tail cap is a hard byte bound for multibyte output", () => {
  const cases = [
    ["euro signs", "€".repeat(30_000), "€"],
    ["two-byte letters", "é".repeat(40_000), "é"],
    ["four-byte emoji", "😀".repeat(20_000), "😀"],
    ["mixed widths", "a€é😀".repeat(20_000), "😀"],
    ["ascii flood", "x".repeat(70_000), "x"],
  ];
  for (const [label, text, tailChar] of cases) {
    const tail = capFailureTail(text);
    assert.ok(
      Buffer.byteLength(tail, "utf8") <= FAILURE_TAIL_MAX_BYTES,
      `${label}: tail is ${Buffer.byteLength(tail, "utf8")} bytes, over the ${FAILURE_TAIL_MAX_BYTES} cap`,
    );
    assert.ok(
      !tail.includes("\uFFFD"),
      `${label}: mid-character byte cut invented a replacement character`,
    );
    assert.ok(tail.endsWith(tailChar), `${label}: tail keeps the last characters`);
  }
});
