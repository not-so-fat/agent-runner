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

/**
 * Sign-in failure shapes the runtime CLIs print when a launch reaches
 * them with no (or a stale) login: each pattern is a phrase a human
 * would read as "this CLI is not signed in", across claude / codex /
 * cursor-agent / muse output. Deliberately textual and conservative —
 * a generic adapter exit with none of these phrases stays a generic
 * adapter failure.
 */
const RUNTIME_AUTH_FAILURE_PATTERNS = [
  /\bnot logged in\b/i,
  /\bplease (?:run|use|log in(?: via)?|sign in(?: via)?)\b[^.\n]*\blogin\b/i,
  /\blog ?in required\b/i,
  /\bauthentication (?:failed|required|error)\b/i,
  /\bunauthori[sz]ed\b/i,
  /\binvalid api key\b/i,
  /\binvalid_api_key\b/i,
  /\b401\b[^.\n]*(?:unauthori[sz]ed|auth|api[_ ]?key)/i,
  /\bapi[_ ]key\b[^.\n]*(?:invalid|missing|not (?:set|found|provided|configured)|required|expired)/i,
  /\bno api key\b/i,
  /\bmissing (?:an? )?api key\b/i,
  /\bcredentials? (?:not found|invalid|expired|missing)\b/i,
  /\bsession (?:expired|invalid)\b[^.\n]*\blogin\b/i,
  /\blogin (?:failed|expired)\b/i,
];

/**
 * Return the last line of `text` that reads as a runtime sign-in
 * failure, or null when no line matches. Used to classify a real launch
 * that exited for missing authentication (stale `yes`/`unknown` probe
 * report) as `runtime_auth_failed` instead of a generic adapter exit.
 */
export function runtimeAuthFailureLine(text) {
  if (typeof text !== "string" || text.length === 0) return null;
  let found = null;
  for (const line of text.split("\n")) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    if (RUNTIME_AUTH_FAILURE_PATTERNS.some((pattern) => pattern.test(trimmed))) {
      found = trimmed;
    }
  }
  return found;
}

/** Failure code for a run that ended on the provider's usage limit. */
export const USAGE_LIMIT_FAILURE_CODE = "usage_limited";
/** Cap applied when a usage-limit error carries no reset time (1h). */
export const USAGE_LIMIT_DEFAULT_BACKOFF_MS = 3_600_000;

/**
 * Usage/rate-limit shapes the CLIs print when the account quota is
 * exhausted ("You've hit your usage limit…", `rate_limit_exceeded`,
 * HTTP 429 quota errors). Matched only on already-failed runs, so a
 * passing mention in successful output never classifies anything.
 *
 * Deliberately tight: every pattern names the usage/rate/quota limit
 * itself. A bare "limit reached/exceeded" (a memory limit, a context
 * window), a bare "rate limit" mention ("apply rate limit per
 * client"), or a bare "too many requests" handler name does NOT
 * match — those phrases in tool/agent output must never cap a client
 * or replace the real failure reason. Source restriction (structured
 * error events and stderr only, see below) does the rest.
 */
const USAGE_LIMIT_PATTERNS = [
  /\bhit (?:your|the) usage limit\b/i,
  /\breached (?:your|the) usage limit\b/i,
  /\busage limit\b[^.\n]*(?:reached|exceeded|exhausted|reset)/i,
  /\busage[_ -]?(?:limit|quota)[_ -]?(?:reached|exceeded|exhausted)\b/i,
  /\bexceeded your\b[^.\n]*(?:quota|usage limit)/i,
  /\binsufficient[_ -]?quota\b/i,
  /\brate[_ -]?limit[_ -]?(?:exceeded|reached|exhausted)\b/i,
  /\brate[_ -]?limited\b/i,
  /\b429\b[^.\n]*(?:rate[_ -]?limit|quota|usage limit|too many requests)/i,
  /\bhttp[ /-]?429\b/i,
  /\bquota (?:exceeded|exhausted|reached)\b/i,
  /\btoo many requests\b[^.\n]*(?:\b429\b|rate[_ -]?limit|quota)/i,
];

/**
 * The human-readable message carried by one output line: for a JSON
 * line, its structured error/message text when present; otherwise the
 * line itself. Lets a Codex `{"type":"error","message":"…"}` event be
 * quoted in a failure reason instead of the raw JSON (or, worse, the
 * systemd footer that followed it on stderr).
 */
export function structuredErrorText(line) {
  if (typeof line !== "string") return null;
  const trimmed = line.trim();
  if (trimmed.length === 0) return null;
  if (trimmed.startsWith("{")) {
    try {
      const obj = JSON.parse(trimmed);
      if (obj !== null && typeof obj === "object") {
        const candidates = [
          obj.error?.message,
          typeof obj.error === "string" ? obj.error : null,
          obj.message,
          typeof obj.result === "string" ? obj.result : null,
        ];
        for (const candidate of candidates) {
          if (typeof candidate === "string" && candidate.trim().length > 0) return candidate.trim();
        }
      }
    } catch {
      // Not JSON after all: fall through to the raw line.
    }
  }
  return trimmed;
}

/**
 * Whether a parsed JSON object is a structured *error* event (as
 * opposed to tool/agent/result output): a `kind: "error"` parsed
 * event, a `type`/`event` naming an error or failure (`error`,
 * `turn.failed`, `response.failed`, …), an error `subtype`
 * (`error_*`, `api_error`), a truthy `is_error` result, or a present
 * `error` field/string carrying the failure.
 */
function isStructuredErrorObject(obj) {
  if (obj.kind === "error") return true;
  const type = typeof obj.type === "string" ? obj.type : "";
  if (/error|failed/i.test(type)) return true;
  const event = typeof obj.event === "string" ? obj.event : "";
  if (/error|failed/i.test(event)) return true;
  const subtype = typeof obj.subtype === "string" ? obj.subtype : "";
  if (/error/i.test(subtype)) return true;
  if (obj.is_error === true || obj.isError === true) return true;
  if ("error" in obj && obj.error != null && obj.error !== false) {
    if (typeof obj.error === "string") return obj.error.trim().length > 0;
    if (typeof obj.error === "object") return true;
  }
  return false;
}

/** Message text carried by a nested message/error value, if any. */
function nestedMessageText(value) {
  if (typeof value === "string") return value;
  if (value !== null && typeof value === "object") {
    if (typeof value.message === "string") return value.message;
    if (typeof value.text === "string") return value.text;
    const content = value.content;
    if (typeof content === "string") return content;
    if (Array.isArray(content)) {
      const parts = content
        .map((block) => (typeof block?.text === "string" ? block.text : null))
        .filter((part) => part !== null);
      if (parts.length > 0) return parts.join("");
    }
  }
  return null;
}

/**
 * The error message of a JSON line ONLY when that line is a structured
 * error event (see `isStructuredErrorObject`), else null. Non-error
 * JSON (Codex `item.completed` tool/agent output, assistant messages,
 * successful results) never matches here, and its raw line is never
 * scanned as a candidate — that is what kept a tool line mentioning
 * "rate limit" from classifying a run as usage-limited.
 */
export function structuredErrorEventText(line) {
  if (typeof line !== "string") return null;
  const trimmed = line.trim();
  if (!trimmed.startsWith("{")) return null;
  let obj;
  try { obj = JSON.parse(trimmed); } catch { return null; }
  if (obj === null || typeof obj !== "object" || Array.isArray(obj)) return null;
  if (!isStructuredErrorObject(obj)) return null;
  const candidates = [
    nestedMessageText(obj.error),
    nestedMessageText(obj.message),
    typeof obj.result === "string" ? obj.result : null,
    typeof obj.text === "string" ? obj.text : null,
  ];
  for (const candidate of candidates) {
    if (typeof candidate === "string" && candidate.trim().length > 0) return candidate.trim();
  }
  return null;
}

const CLOCK_TIME_RE = /(\d{1,2}):(\d{2})(?::(\d{2}))?\s*([AaPp]\.?[Mm]\.?)?\b/;
const ISO_DATETIME_RE = /(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?(Z|[+-]\d{2}:?\d{2})?/;
const RELATIVE_RESET_RE = /(?:\bafter\b|\bin\b|\bagain\b)[^.\n]{0,24}?(\d+(?:\.\d+)?)\s*(seconds?|secs?|minutes?|mins?|hours?|hrs?)\b/i;
const EPOCH_RESET_RE = /\b(?:resetat|resetsat|reset_at|retryafter|retry_after)\s*[:=]?\s*(\d{10,})\b/i;

/**
 * Parse the reset time a usage-limit error announces, relative to
 * `now` (ms epoch, function, or Date). Handles an ISO datetime
 * ("resets at 2026-12-24T06:43:00Z"), a same-day clock time ("try
 * again at 10:43 PM" — a time already past today rolls to tomorrow),
 * a relative delay ("retry in 2 hours"), and epoch `resetAt` values.
 * Returns ms epoch or null when the text carries no usable reset; a
 * parsed time in the past is never returned (the caller applies its
 * default backoff instead).
 */
export function parseUsageLimitReset(text, now = Date.now()) {
  if (typeof text !== "string" || text.length === 0) return null;
  const nowMs = typeof now === "function" ? now() : now instanceof Date ? now.getTime() : now;
  if (!Number.isFinite(nowMs)) return null;

  const iso = ISO_DATETIME_RE.exec(text);
  if (iso) {
    let candidate;
    if (iso[7]) {
      candidate = Date.parse(iso[0].replace(/([+-]\d{2})(\d{2})$/, "$1:$2"));
    } else {
      candidate = new Date(
        Number(iso[1]), Number(iso[2]) - 1, Number(iso[3]),
        Number(iso[4]), Number(iso[5]), Number(iso[6] ?? 0),
      ).getTime();
    }
    if (Number.isFinite(candidate) && candidate > nowMs) return candidate;
    return null;
  }

  const epoch = EPOCH_RESET_RE.exec(text);
  if (epoch) {
    const value = Number(epoch[1]);
    const candidate = epoch[1].length >= 13 ? value : value * 1_000;
    if (Number.isFinite(candidate) && candidate > nowMs) return candidate;
    return null;
  }

  const relative = RELATIVE_RESET_RE.exec(text);
  if (relative) {
    const amount = Number(relative[1]);
    const unit = relative[2].toLowerCase();
    const factor = unit.startsWith("h") ? 3_600_000 : unit.startsWith("m") ? 60_000 : 1_000;
    if (Number.isFinite(amount) && amount > 0) return Math.round(nowMs + amount * factor);
    return null;
  }

  // "try again at 10:43 PM" / "resets at 22:43": require reset context
  // shortly before the clock time so an unrelated time never parses.
  const clock = CLOCK_TIME_RE.exec(text);
  if (clock) {
    const context = text.slice(Math.max(0, clock.index - 40), clock.index);
    if (/\b(?:again|retry|reset(?:s)?|available|back|until|at)\b[^.\n]*$/i.test(context)) {
      let hour = Number(clock[1]);
      const minute = Number(clock[2]);
      const second = Number(clock[3] ?? 0);
      const meridiem = clock[4]?.toLowerCase().replace(".", "");
      if (meridiem === "pm" && hour < 12) hour += 12;
      if (meridiem === "am" && hour === 12) hour = 0;
      if (hour <= 23 && minute <= 59 && second <= 59) {
        const base = new Date(nowMs);
        let candidate = new Date(
          base.getFullYear(), base.getMonth(), base.getDate(), hour, minute, second,
        ).getTime();
        if (candidate <= nowMs) candidate += 24 * 3_600_000;
        return candidate;
      }
    }
  }
  return null;
}

/**
 * Find the last usage/rate-limit error in `text`, returning
 * `{ text, resetAt }` with the client's own wording and the parsed
 * reset time or null. Null when no line matches.
 *
 * Source-restricted to an *error* source — the CLI's stderr, the
 * texts of parsed `kind: "error"` events, or an explicit error
 * message: plain lines are candidates, and JSON lines are candidates
 * only through their structured-error message (non-error JSON lines
 * are skipped whole, never scanned raw). Do NOT pass raw stdout
 * (tool/agent output) here; use `usageLimitFromStructuredText` for
 * stdout tails.
 */
export function usageLimitFromText(text, { now = Date.now() } = {}) {
  if (typeof text !== "string" || text.length === 0) return null;
  let found = null;
  for (const line of text.split("\n")) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    // JSON lines count only as structured error events; a non-error
    // JSON line (tool/agent output) is skipped, never matched raw.
    const candidate = trimmed.startsWith("{") ? structuredErrorEventText(line) : trimmed;
    if (candidate === null) continue;
    if (USAGE_LIMIT_PATTERNS.some((pattern) => pattern.test(candidate))) {
      found = { text: candidate, resetAt: parseUsageLimitReset(candidate, now) };
    }
  }
  return found;
}

/**
 * Find the last usage/rate-limit error among the *structured error
 * events* in `text` (typically a raw stdout tail): only JSON lines
 * that are error events (`type` error/failed, an `error` field, an
 * error subtype, or an `is_error` result) contribute their message.
 * Plain lines and non-error JSON (tool output, agent messages) never
 * match, so stdout can confirm a usage limit only when the CLI
 * itself reported it as an error event.
 */
export function usageLimitFromStructuredText(text, { now = Date.now() } = {}) {
  if (typeof text !== "string" || text.length === 0) return null;
  let found = null;
  for (const line of text.split("\n")) {
    const candidate = structuredErrorEventText(line);
    if (candidate === null) continue;
    if (USAGE_LIMIT_PATTERNS.some((pattern) => pattern.test(candidate))) {
      found = { text: candidate, resetAt: parseUsageLimitReset(candidate, now) };
    }
  }
  return found;
}

/**
 * systemd-run / `/usr/bin/time`-style footer lines appended to stderr
 * after the child exits ("Memory swap peak: 0B", "Elapsed time: …").
 * They describe the containment unit, never the failure, so they must
 * never become a job's failure reason.
 */
const ADAPTER_FOOTER_PATTERNS = [
  /^memory (?:swap )?peak\b/i,
  /^maximum resident set size\b/i,
  /^(?:user|system|elapsed|cpu) time\b/i,
  /^percent of cpu\b/i,
  /^average (?:total|user|system)\b/i,
  /^major \(page\) faults\b/i,
  /^minor \(page\) faults\b/i,
  /^(?:voluntary|involuntary) context switches\b/i,
  /^exit status\s*:/i,
  /^main process exited\b/i,
  /^consumed [\d.]+[a-z%]* (?:cpu time|memory)/i,
];

/** Whether `line` is containment/systemd footer noise, not an error. */
export function isAdapterFooterLine(line) {
  if (typeof line !== "string") return false;
  const trimmed = line.trim();
  return ADAPTER_FOOTER_PATTERNS.some((pattern) => pattern.test(trimmed));
}

/**
 * The last meaningful failure line in `text`: structured message for
 * JSON lines, skipping blank, redacted-only and footer lines. Null
 * when nothing meaningful remains.
 */
export function lastFailureLine(text) {
  if (typeof text !== "string" || text.length === 0) return null;
  const lines = text.split("\n");
  for (let i = lines.length - 1; i >= 0; i -= 1) {
    const candidate = structuredErrorText(lines[i]);
    if (candidate === null || candidate === "[redacted]") continue;
    if (isAdapterFooterLine(candidate)) continue;
    return candidate;
  }
  return null;
}

/**
 * The last structured error message in `text`: the message of the last
 * JSON line that is an error event (`type` mentioning error/failed or
 * carrying an `error` field/string). Falls back to null — plain-text
 * lines are `lastFailureLine`'s job, this is only for structured ones.
 */
export function lastStructuredErrorText(text) {
  if (typeof text !== "string" || text.length === 0) return null;
  let found = null;
  for (const line of text.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed.startsWith("{")) continue;
    let obj;
    try { obj = JSON.parse(trimmed); } catch { continue; }
    if (obj === null || typeof obj !== "object") continue;
    const type = typeof obj.type === "string" ? obj.type : "";
    const isErrorShape = /error|failed/i.test(type) || "error" in obj;
    if (!isErrorShape) continue;
    const message = structuredErrorText(trimmed);
    if (message !== null && message !== trimmed) found = message;
    else if (message !== null) found = message;
  }
  return found;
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
/**
 * The one shape a failure's result link may take:
 * `{ artifactRef, path, sizeBytes, sha256 }` — identity and location
 * only, never content. Anything else is dropped.
 */
export function normalizeFailureResultLink(input) {
  if (input === null || typeof input !== "object") return null;
  const { artifactRef, path, sizeBytes, sha256 } = input;
  if (typeof artifactRef !== "string" || !/^outbox:[A-Za-z0-9][A-Za-z0-9._:-]{0,255}:result$/.test(artifactRef)) return null;
  if (typeof path !== "string" || path.length === 0 || path.length > 4096 || !path.startsWith("/") || path.includes("\0")) return null;
  if (!Number.isInteger(sizeBytes) || sizeBytes < 0) return null;
  if (typeof sha256 !== "string" || !/^[0-9a-f]{64}$/.test(sha256)) return null;
  return { artifactRef, path, sizeBytes, sha256 };
}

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
  // The one terminal shape every failed job carries in status and in its
  // terminal event: `failure: { code, reason, … }`. A code/reason pair is
  // a real failure even when the CLI exited 0 (e.g. the worker's result
  // outcome was blocked), so it is never dropped as a success capture.
  const code = typeof input.code === "string" && input.code.length > 0
    ? scrubFailureSecrets(input.code, secretValues)
    : null;
  const reason = typeof input.reason === "string" && input.reason.length > 0
    ? capFailureTail(scrubFailureSecrets(input.reason, secretValues))
    : null;
  // Provider reset time for a usage-limit failure (ms epoch): the one
  // numeric passthrough, kept only when it is a real timestamp.
  const resetAt = Number.isFinite(input.resetAt) && input.resetAt >= 0 ? input.resetAt : null;
  // Login fingerprint the cap was observed on (NOT-1541): the one
  // string passthrough, kept only in the one safe hash shape this
  // codebase mints — never a credential value.
  const capLogin = typeof input.capLogin === "string" && /^[a-z][a-z0-9_-]*:[0-9a-f]{16}$/.test(input.capLogin)
    ? input.capLogin
    : null;
  // Link to the worker's full result file (set by the dispatcher when
  // it publishes that file with a failed terminal): `reason` is only a
  // short excerpt, the linked file is the whole result.
  const result = normalizeFailureResultLink(input.result);
  const shaped = {
    ...(code ? { code } : {}),
    ...(reason ? { reason } : {}),
    ...(resetAt !== null ? { resetAt } : {}),
    ...(capLogin !== null ? { capLogin } : {}),
    ...(result !== null ? { result } : {}),
    exitCode, signal, stderrTail, stdoutTail,
  };
  if (code || reason) return shaped;
  if (exitCode === 0 && signal === null && stderrTail.length === 0 && stdoutTail.length === 0) {
    return null;
  }
  if (exitCode === 0 && signal === null) {
    // A success result that happens to carry captured output is not a
    // failure; tails are only stored for a failing run.
    return null;
  }
  return shaped;
}

/**
 * Build the structured failure for a failed adapter run from its exit
 * code/signal and raw captured tails. Unlike `normalizeFailure`, the
 * caller has already classified the run as failed, so a failure is
 * always returned (possibly with empty tails).
 */
export function buildFailure({ exitCode = null, signal = null, stderrTail = "", stdoutTail = "", code = null, reason = null, resetAt = null, capLogin = null } = {}, secretValues = []) {
  const shaped = {
    exitCode: Number.isInteger(exitCode) ? exitCode : null,
    signal: typeof signal === "string" && signal.length > 0 ? signal : null,
    stderrTail: sanitizeFailureTail(stderrTail, secretValues),
    stdoutTail: sanitizeFailureTail(stdoutTail, secretValues),
  };
  if (typeof code === "string" && code.length > 0) {
    shaped.code = scrubFailureSecrets(code, secretValues);
  }
  if (typeof reason === "string" && reason.length > 0) {
    shaped.reason = capFailureTail(scrubFailureSecrets(reason, secretValues));
  }
  if (Number.isFinite(resetAt) && resetAt >= 0) {
    shaped.resetAt = resetAt;
  }
  if (typeof capLogin === "string" && /^[a-z][a-z0-9_-]*:[0-9a-f]{16}$/.test(capLogin)) {
    shaped.capLogin = capLogin;
  }
  return shaped;
}
