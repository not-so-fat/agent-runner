// Structured adapter-failure capture: a capped stdout/stderr tail plus the
// exit code or killing signal, scrubbed of secrets before it is persisted
// on a job record or returned through a status snapshot.
//
// The tail keeps the LAST `FAILURE_TAIL_MAX_LINES` lines and the LAST
// `FAILURE_TAIL_MAX_BYTES` bytes of each stream, whichever bound is
// smaller, so a flooded adapter cannot grow the stored record without
// limit while the most recent (diagnosable) output survives.

/** Maximum retained tail size per stream, in bytes (64 KiB). */
export const FAILURE_TAIL_MAX_BYTES = 64 * 1024;
/** Maximum retained tail lines per stream. */
export const FAILURE_TAIL_MAX_LINES = 200;
/** Replacement text for scrubbed secret values in a failure tail. */
export const FAILURE_REDACTION = "[redacted]";

/**
 * Cap `text` to its last FAILURE_TAIL_MAX_LINES lines and last
 * FAILURE_TAIL_MAX_BYTES bytes, whichever keeps less. A byte cut drops
 * the partial first line it creates rather than storing a fragment.
 */
export function capFailureTail(text) {
  let out = String(text ?? "");
  if (out.length === 0) return out;
  const lines = out.split("\n");
  if (lines.length > FAILURE_TAIL_MAX_LINES) {
    out = lines.slice(-FAILURE_TAIL_MAX_LINES).join("\n");
  }
  if (Buffer.byteLength(out, "utf8") > FAILURE_TAIL_MAX_BYTES) {
    const buf = Buffer.from(out, "utf8");
    // The byte cut can land inside a multibyte character. Advance past
    // any UTF-8 continuation bytes so decoding starts on a character
    // boundary: a mid-character start would decode to U+FFFD, whose
    // 3-byte UTF-8 encoding can push the tail back over the cap.
    let start = buf.length - FAILURE_TAIL_MAX_BYTES;
    while (start < buf.length && (buf[start] & 0xc0) === 0x80) start += 1;
    out = buf.subarray(start).toString("utf8");
    const firstBreak = out.indexOf("\n");
    if (firstBreak >= 0) out = out.slice(firstBreak + 1);
  }
  return out;
}

// Patterns for credential shapes that must never survive into a stored
// tail, even when the exact secret value is unknown to the scrubber
// (a value echoed by the adapter rather than handed over directly).
const TOKEN_SHAPE_PATTERNS = [
  // Provider keys: sk-..., sk-proj-...
  /\bsk-(?:proj-)?[A-Za-z0-9_-]{8,}\b/g,
  // GitHub tokens: ghp_/gho_/ghu_/ghs_/ghr_... and fine-grained PATs.
  /\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{8,}\b/g,
  /\bgithub_pat_[A-Za-z0-9_]{8,}\b/g,
  // Slack tokens: xoxb-/xoxp-/xoxa-/xoxr-/xoxs-...
  /\bxox[baprs]-[A-Za-z0-9-]{8,}\b/g,
  // AWS access key ids.
  /\bAKIA[0-9A-Z]{12,}\b/g,
  // JWTs (three base64url segments, header starting eyJ).
  /\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b/g,
];

/**
 * Replace every secret in `text` with `[redacted]`: each known secret
 * value in `secretValues` (exact occurrences, longest first), then the
 * credential shapes above, then values after `token=`/`key=`-style
 * labels, and finally the credential carried by any `Authorization:`
 * scheme (Bearer, Basic, …) or a standalone `Bearer` value.
 */
export function scrubFailureSecrets(text, secretValues = []) {
  let out = String(text ?? "");
  // No minimum length: the launch-spec validators accept any non-empty
  // run token or grant reference, so even a two- or three-character
  // credential value handed to the job must be scrubbed when echoed.
  const values = [...new Set(
    (secretValues ?? []).filter((v) => typeof v === "string" && v.length > 0),
  )].sort((a, b) => b.length - a.length);
  for (const value of values) {
    if (out.includes(value)) out = out.split(value).join(FAILURE_REDACTION);
  }
  for (const pattern of TOKEN_SHAPE_PATTERNS) {
    out = out.replace(pattern, FAILURE_REDACTION);
  }
  // Labelled values first: this also covers Digest-style Authorization
  // parameters (username=/response=/nonce=...) that follow the scheme.
  out = out.replace(
    /\b(token|access[_-]?token|refresh[_-]?token|api[_-]?key|apikey|password|passwd|secret|private[_-]?key|key|username|response|nonce|cnonce|opaque)\s*[:=]\s*("[^"]*"|'[^']*'|[^\s"',;]+)/gi,
    (_match, label) => `${label}=${FAILURE_REDACTION}`,
  );
  // Any Authorization scheme (Bearer, Basic, Token, ... or none): consume
  // the scheme word when present plus the credential that follows it, so
  // a non-Bearer credential never survives behind a redacted scheme name.
  out = out.replace(
    /\bAuthorization\s*:\s*(?:[A-Za-z][A-Za-z0-9_-]*\s+)?(?:"[^"]*"|'[^']*'|[^\s"',;]+)/gi,
    `Authorization: ${FAILURE_REDACTION}`,
  );
  out = out.replace(
    /\bBearer\s+[^\s"',;]+/gi,
    `Bearer ${FAILURE_REDACTION}`,
  );
  return out;
}

/** Scrub then cap one stream tail. */
export function sanitizeFailureTail(text, secretValues = []) {
  return capFailureTail(scrubFailureSecrets(text, secretValues));
}

/**
 * Normalize arbitrary failure input (an adapter result, a completion
 * payload, …) into the stored shape
 * `{ exitCode, signal, stderrTail, stdoutTail }`, scrubbing and capping
 * both tails. Returns null when there is no failure to store: no input,
 * a zero exit with no signal, and no tails — successful runs keep the
 * exact current behaviour with no failure field.
 */
export function normalizeFailure(input, secretValues = []) {
  if (input === null || typeof input !== "object") return null;
  const exitCode = Number.isInteger(input.exitCode)
    ? input.exitCode
    : (Number.isInteger(input.exit_code) ? input.exit_code : null);
  const signal = typeof input.signal === "string" && input.signal.length > 0
    ? input.signal
    : null;
  const stderrTail = sanitizeFailureTail(
    input.stderrTail ?? input.stderr ?? "",
    secretValues,
  );
  const stdoutTail = sanitizeFailureTail(
    input.stdoutTail ?? input.stdout ?? "",
    secretValues,
  );
  if (exitCode === 0 && signal === null && stderrTail.length === 0 && stdoutTail.length === 0) {
    return null;
  }
  if (exitCode === 0 && signal === null) {
    // A success result that happens to carry captured output is not a
    // failure; tails are only stored for a failing run.
    return null;
  }
  return { exitCode, signal, stderrTail, stdoutTail };
}

/**
 * Build the structured failure for a failed adapter run from its exit
 * code/signal and raw captured tails. Unlike `normalizeFailure`, the
 * caller has already classified the run as failed, so a failure is
 * always returned (possibly with empty tails).
 */
export function buildFailure({ exitCode = null, signal = null, stderrTail = "", stdoutTail = "" } = {}, secretValues = []) {
  return {
    exitCode: Number.isInteger(exitCode) ? exitCode : null,
    signal: typeof signal === "string" && signal.length > 0 ? signal : null,
    stderrTail: sanitizeFailureTail(stderrTail, secretValues),
    stdoutTail: sanitizeFailureTail(stdoutTail, secretValues),
  };
}
