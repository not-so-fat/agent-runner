// Fenced node outbox: untrusted run artifacts in, published briefs out.
//
// A worker finishes a claimed job on a remote node and wants to return
// its result file and transcript to the leader's VPS briefs tree. The
// submitted result path is mapped exactly as the worker resolved it
// (`join(workspaceRoot, resultFileName)` — bytes are copied verbatim,
// never re-serialized, and the brief/prompt wording is never touched),
// but the file itself is untrusted: it may be a symlink, a traversal, a
// stale-fence upload, or a payload for another leader or a ledger path.
// So the worker first *stages* each artifact into this isolated per-job
// outbox under its claim fence, recording length and SHA-256 per
// sequenced artifact kind (`result`, `transcript`). Staging never
// follows a final-component symlink, never reads a source under a
// forbidden root (ledger trees, leader trees) or inside the briefs
// destination, and binds the upload to one leader and one fence. Every
// untrusted read (source staging, staged revalidation at publish,
// manifests) opens the pathname once with O_NOFOLLOW and validates and
// reads that same descriptor — regular-file type, single-link inode
// identity against the pre-open check, canonical authorization, and
// a capped read whose length/hash must match — so a producer swapping
// the pathname mid-check (or hardlinking a forbidden inode behind an
// allowed pathname) cannot redirect the read to a forbidden or
// oversized target.
//
// *Publish* re-validates every staged file (symlink, length, hash)
// before writing the bundle to a temporary directory inside the
// authorized destination `<briefsRoot>/<leaderSegment>/<jobId>/` and
// atomically renaming it into place — the manifest lands last inside
// the bundle, so a destination directory is either complete or absent.
// The leader segment is derived from the job owner: an owner of the
// form `leader:<name>` maps to folder `<name>` (the `leader:` prefix
// is stripped), and any other owner is used as-is; the result must
// still be a single safe path segment (see `outboxLeaderSegment`).
// Publishing is driven by the dispatcher's pre-terminal hook
// (`createOutboxPreTerminalHook`, wired as `preTerminalHook` in
// jobs.js), but the hook only *prepares* the bundle (temp dir beside
// the destination, nothing visible at the destination yet): the
// dispatcher defers the rename until its terminal transaction has
// committed under the same owner and fence the bundle was prepared
// for, and aborts (deletes the temp bundle) when that transaction
// fails. A transfer, cancel, lease loss or lease expiry landing while
// the hook runs therefore fails the terminal compare-and-swap and
// leaves no published bundle behind — never a stale bundle under a
// former owner, never a success bundle with no terminal record. The
// terminal commit's callback row starts `held` with the bundle's
// recovery descriptor persisted beside it, and the dispatcher activates
// it only after the deferred rename succeeds — so a success callback
// can never fire ahead of the published files, and a deferred-commit
// failure (destination swapped after preparation, rename error)
// surfaces from `complete()` with the callback still held, never
// dispatchable. A crash between the rename and activation is recovered
// from the descriptor (`recoverPublication`, wired as the dispatcher's
// `recoverDeferredPublication`): an already-renamed identical bundle
// verifies without rewriting, a never-renamed one is published from
// the staged copies. A hook rejection at prepare time (missing
// required result, integrity failure, wrong fence/leader) still
// withholds the terminal record entirely on the completed path —
// the job stays running (and is eventually `lost` on lease expiry)
// while the staged partial artifacts remain inspectable in the
// outbox. The one exception is a valid declared blocked/failed
// worker result (NOT-1753): a `worker_blocked`/`worker_failed`
// terminal whose job declares `result.path` and whose staged result
// parses to the matching outcome — with the summary the terminal
// carries, i.e. the bytes from the declared result file the node
// read to decide the outcome, not a decoy staged under
// `outboxReturn.resultFileName` — publishes through the same
// deferred path (wake held until the rename lands, terminal stays
// failed); a failed terminal without that matching evidence —
// missing, malformed, mismatched, an unrelated failure, a
// cancellation — publishes nothing and commits normally. The node
// stages a snapshot of the exact bytes it read from the declared
// `result.path` to decide those two failures (src/node.js), so the
// staged bytes are the deciding bytes even if the file is rewritten
// during transcript staging; the summary check here is the hook-side
// binding.
// Direct callers use `publish()` = prepare + commit in one step;
// `preparePublish()` exposes the deferred handle the hook registers
// with the dispatcher.
//
// A duplicate upload of the same bytes for a kind is a no-op returning
// the first sequenced entry; publishing an already-published identical
// bundle returns the existing manifest without rewriting anything, so a
// retry yields the byte-identical result exactly once. Different bytes
// for an already-staged kind (or an already-published bundle) conflict
// and are rejected without touching what is staged or published.

import { createHash } from "node:crypto";
import {
  closeSync,
  constants,
  existsSync,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  readSync,
  readlinkSync,
  realpathSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { basename, dirname, join, resolve, sep } from "node:path";

/** Artifact kind for the job's submitted result file. */
export const RESULT_KIND = "result";
/** Artifact kind for the sequenced event transcript. */
export const TRANSCRIPT_KIND = "transcript";

/** Fixed published filename and media type per artifact kind. */
export const OUTBOX_ARTIFACT_KINDS = Object.freeze({
  [RESULT_KIND]: Object.freeze({ filename: "result.json", mediaType: "application/json" }),
  [TRANSCRIPT_KIND]: Object.freeze({ filename: "transcript.log", mediaType: "text/plain" }),
});

const KIND_NAMES = new Set(Object.keys(OUTBOX_ARTIFACT_KINDS));

// Worker-declared result outcomes (contract/agent-result.md): a job
// carrying `result.path` whose fenced ```agent-result block says
// `blocked`/`failed` fails on the node as `worker_blocked` /
// `worker_failed` (exit 0, summary as reason). For those two failure
// codes the staged result must match the terminal (outcome and
// summary) to publish. Every other failed ending of a job declaring
// `result.path` returns the worker's result file too, bound by name
// instead (see createOutboxPreTerminalHook); a cancellation never
// publishes.
const WORKER_RESULT_FAILURE_OUTCOMES = Object.freeze({
  worker_blocked: "blocked",
  worker_failed: "failed",
});
const AGENT_RESULT_OUTCOMES = new Set(["done", "partial", "blocked", "failed"]);

/**
 * Parse `{ outcome, summary }` from a staged result's bytes, mirroring
 * the node's agent-result reader (src/node.js `parseAgentResult`):
 * a fenced ```agent-result block carrying a readable outcome, else
 * null. Duplicated here because this module must not import the node
 * (node.js reaches this module through src/private-features.js).
 */
function parseAgentResultBlock(text) {
  if (typeof text !== "string") return null;
  const match = /```agent-result[^\S\r\n]*\r?\n([\s\S]*?)```/.exec(text);
  if (!match) return null;
  let parsed;
  try { parsed = JSON.parse(match[1].trim()); } catch { return null; }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  if (!AGENT_RESULT_OUTCOMES.has(parsed.outcome)) return null;
  return {
    outcome: parsed.outcome,
    summary: typeof parsed.summary === "string" && parsed.summary.length > 0 ? parsed.summary : null,
  };
}

// The failure code a completion carries: the structured failure's
// code when present, else the `code:` prefix the node/dispatcher
// derive from a bare reason (see jobs.js #commitTerminal).
function completionFailureCode(ctx) {
  const candidates = [ctx?.failure?.code, ctx?.failure?.reason, ctx?.reason];
  for (const candidate of candidates) {
    if (typeof candidate !== "string" || candidate.length === 0) continue;
    if (Object.hasOwn(WORKER_RESULT_FAILURE_OUTCOMES, candidate)) return candidate;
    const prefix = /^([a-z][a-z0-9_]*):\s*/.exec(candidate)?.[1];
    if (prefix && Object.hasOwn(WORKER_RESULT_FAILURE_OUTCOMES, prefix)) return prefix;
    if (typeof ctx?.failure?.code === "string" && ctx.failure.code.length > 0) return ctx.failure.code;
  }
  return null;
}

function declaredResultPath(job) {
  const path = job?.result?.path;
  return typeof path === "string" && path.length > 0 ? path : null;
}

// The summary a `worker_blocked`/`worker_failed` terminal carries:
// the node sets the failure reason to the declared result's summary
// verbatim (truncated to 500 chars), or to the bare outcome word when
// the result has no summary. Compare that summary verbatim — never
// strip a `worker_blocked:`/`worker_failed:` prefix, because a
// worker summary may itself start with that prefix and the node
// passes it through unchanged. Returns the verbatim summary, or null
// when the terminal carries none to bind against (the bare outcome
// word, or the bare failure code, the node/dispatcher fallbacks).
function completionFailureSummary(ctx, expectedOutcome) {
  const candidates = [ctx?.failure?.reason, ctx?.reason];
  for (const candidate of candidates) {
    if (typeof candidate !== "string" || candidate.length === 0) continue;
    if (candidate === expectedOutcome) return null;
    if (
      (expectedOutcome === "blocked" && candidate === "worker_blocked")
      || (expectedOutcome === "failed" && candidate === "worker_failed")
    ) return null;
    return candidate;
  }
  return null;
}

const SAFE_SEGMENT = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;
const MAX_SYMLINK_HOPS = 40;
let tmpCounter = 0;

// No-follow open flags for untrusted reads: O_NOFOLLOW makes the final
// component fail ELOOP when it is a symlink at open time, so the bytes
// read always come from the inode the descriptor names — a producer
// swapping the pathname afterwards cannot redirect the read. Where
// O_NOFOLLOW is unavailable the descriptor-identity checks below still
// bind the read to the checked file.
const OPEN_FLAGS = constants.O_RDONLY
  | (constants.O_NOFOLLOW ?? 0)
  | (constants.O_NONBLOCK ?? 0);
const FD_DELETED_SUFFIX = " (deleted)";

// Canonical location of an open descriptor via /proc/self/fd (Linux):
// the kernel reports the opened dentry's true path, so a pathname swap
// after open (including unlink, which appends " (deleted)") cannot
// change where the descriptor's bytes live. Null where /proc is absent.
function fdCanonicalPath(fd) {
  let target = null;
  try {
    target = readlinkSync(`/proc/self/fd/${fd}`);
  } catch {
    try { target = realpathSync(`/proc/self/fd/${fd}`); } catch { target = null; }
  }
  if (target === null) return null;
  return target.endsWith(FD_DELETED_SUFFIX)
    ? target.slice(0, -FD_DELETED_SUFFIX.length)
    : target;
}

const isSafeRelativeName = (name) => typeof name === "string"
  && name.length > 0 && name.length <= 1024
  && !name.startsWith("/") && !name.includes("\0") && !name.includes("\\")
  && name.split("/").every((segment) => segment !== "" && segment !== "." && segment !== "..");

const TERMINAL_CODE_RE = /^[a-z][a-z0-9_]{0,63}$/;
function shapeTerminal(terminal) {
  if (!terminal || typeof terminal !== "object") return null;
  if (terminal.status !== "completed" && terminal.status !== "failed") return null;
  const failureCode = terminal.status === "failed"
    && typeof terminal.failureCode === "string" && TERMINAL_CODE_RE.test(terminal.failureCode)
    ? terminal.failureCode
    : null;
  return { status: terminal.status, failureCode };
}

export class OutboxError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "OutboxError";
    this.code = code;
  }
}

function fail(code, message) {
  throw new OutboxError(code, message);
}

export function sha256Hex(bytes) {
  return createHash("sha256").update(bytes).digest("hex");
}

/** Opaque staged reference for an artifact kind, used in artifact events. */
export function stagedArtifactRef(jobId, kind) {
  if (typeof jobId !== "string" || jobId.length === 0) {
    throw new TypeError("jobId must be a non-empty string");
  }
  if (!KIND_NAMES.has(kind)) throw new TypeError(`unknown outbox artifact kind: ${kind}`);
  return `outbox:${jobId}:${kind}`;
}

function assertSafeSegment(value, field) {
  if (
    typeof value !== "string" ||
    !SAFE_SEGMENT.test(value) ||
    value === "." ||
    value === ".." ||
    value.includes("..")
  ) {
    fail("unsafe_path", `${field} must be a single safe path segment, got ${JSON.stringify(value)}`);
  }
  return value;
}

const LEADER_OWNER_PREFIX = "leader:";

/**
 * Map a job owner to its outbox leader folder segment: a `leader:<name>`
 * owner maps to `<name>` (the `leader:` prefix is stripped, so
 * `leader:personal` publishes under `personal`); any other owner is
 * returned unchanged. Pure mapping only — validation is
 * `assertOutboxLeaderSegment`'s job, so unsafe mapped owners (`..`,
 * containing `/`, or empty) are still refused `unsafe_path` there
 * and at every `FencedOutbox` entry point. The safety regex itself
 * is unchanged for all other values.
 */
export function outboxLeaderSegment(ownerId) {
  if (typeof ownerId === "string" && ownerId.startsWith(LEADER_OWNER_PREFIX)) {
    return ownerId.slice(LEADER_OWNER_PREFIX.length);
  }
  return ownerId;
}

/** `outboxLeaderSegment` plus the single-safe-segment check (`unsafe_path`). */
export function assertOutboxLeaderSegment(ownerId) {
  return assertSafeSegment(outboxLeaderSegment(ownerId), "leaderId");
}

// Canonical form of a path: longest existing prefix resolved with
// realpath (symlinks followed to their real location), missing suffix
// re-appended. Dangling links are followed via their target; cycles or
// over-long chains canonicalize to null (never authorized). Mirrors the
// containment helper in node.js.
function canonicalPath(path) {
  let current = resolve(path);
  const suffix = [];
  const visited = new Set();
  for (let hops = 0; hops <= MAX_SYMLINK_HOPS; hops += 1) {
    try {
      const real = realpathSync(current);
      return suffix.length ? join(real, ...suffix.reverse()) : real;
    } catch {
      let linkStat = null;
      try { linkStat = lstatSync(current); } catch { linkStat = null; }
      if (linkStat?.isSymbolicLink()) {
        if (visited.has(current)) return null;
        visited.add(current);
        let target;
        try {
          target = resolve(dirname(current), readlinkSync(current));
        } catch {
          return null;
        }
        current = suffix.length ? join(target, ...[...suffix].reverse()) : target;
        suffix.length = 0;
        continue;
      }
      const parent = dirname(current);
      if (parent === current) return resolve(path);
      suffix.push(basename(current));
      current = parent;
    }
  }
  return null;
}

function isUnder(root, path) {
  return path === root || path.startsWith(root + sep);
}

function canonicalRoot(path, field) {
  if (typeof path !== "string" || path.length === 0) {
    throw new TypeError(`${field} must be a non-empty string`);
  }
  mkdirSync(path, { recursive: true });
  const canonical = canonicalPath(path);
  if (canonical === null) fail("unsafe_path", `${field} ${path} does not resolve (symlink cycle?)`);
  return canonical;
}

export class FencedOutbox {
  #root;
  #briefsRoot;
  #forbiddenRoots;
  #allowedSourceRoots;
  #now;
  #maxBytes;
  #beforeFileOpen;
  #afterFileOpen;

  /**
   * @param {object} options
   * @param {string} options.root Isolated node outbox root (staging lives here).
   * @param {string} options.briefsRoot Authorized VPS briefs destination root.
   * @param {string[]} [options.forbiddenRoots] Roots never read or published
   *   into (ledger trees, leader trees). Sources or destinations
   *   canonicalizing under one are rejected before any file is read.
   * @param {string[]} [options.allowedSourceRoots] When non-empty, staged
   *   sources must canonicalize under one of these roots.
   * @param {() => number} [options.now] Clock (virtual in tests).
   * @param {number} [options.maxBytes] Per-artifact size cap (untrusted input).
   * @param {(path: string, purpose: string) => void} [options.beforeFileOpen]
   *   Test seam invoked immediately before each no-follow open (purpose is
   *   "source", "staged", "manifest", or "published"); production wiring
   *   omits it. It
   *   exists so tests can swap a pathname deterministically inside the
   *   check-then-open window and prove the descriptor pins the read.
   * @param {(fd: number, path: string, purpose: string) => void} [options.afterFileOpen]
   *   Test seam invoked right after open, before any byte is read.
   */
  constructor({
    root, briefsRoot, forbiddenRoots = [], allowedSourceRoots = [],
    now = Date.now, maxBytes = 32 * 1024 * 1024,
    beforeFileOpen = null, afterFileOpen = null,
  } = {}) {
    if (typeof now !== "function") throw new TypeError("now must be a function");
    if (!Number.isInteger(maxBytes) || maxBytes < 1) {
      throw new TypeError("maxBytes must be a positive integer");
    }
    if (beforeFileOpen !== null && typeof beforeFileOpen !== "function") {
      throw new TypeError("beforeFileOpen must be a function or null");
    }
    if (afterFileOpen !== null && typeof afterFileOpen !== "function") {
      throw new TypeError("afterFileOpen must be a function or null");
    }
    if (!Array.isArray(forbiddenRoots) || !Array.isArray(allowedSourceRoots)) {
      throw new TypeError("forbiddenRoots and allowedSourceRoots must be arrays of paths");
    }
    this.#root = canonicalRoot(root, "outbox root");
    this.#briefsRoot = canonicalRoot(briefsRoot, "briefsRoot");
    if (isUnder(this.#root, this.#briefsRoot) || isUnder(this.#briefsRoot, this.#root)) {
      fail("forbidden_destination", "outbox root and briefsRoot must be disjoint; staging must never alias the published tree");
    }
    this.#forbiddenRoots = forbiddenRoots
      .map((p) => canonicalPath(p))
      .filter((p) => p !== null);
    this.#allowedSourceRoots = allowedSourceRoots
      .map((p) => canonicalPath(p))
      .filter((p) => p !== null);
    this.#now = now;
    this.#maxBytes = maxBytes;
    this.#beforeFileOpen = beforeFileOpen;
    this.#afterFileOpen = afterFileOpen;
  }

  get root() { return this.#root; }
  get briefsRoot() { return this.#briefsRoot; }
  /** Per-artifact size cap in bytes (untrusted input bound). */
  get maxBytes() { return this.#maxBytes; }

  #stagingDir(jobId) {
    return join(this.#root, "staging", jobId);
  }

  #manifestPath(jobId) {
    return join(this.#stagingDir(jobId), "manifest.json");
  }

  // Validate a presented fence shape and lease currency. Binding to the
  // fence recorded at first staging is checked separately; the
  // dispatcher's own fence check remains authoritative for terminal
  // writes (see jobs.js) — this is the outbox-side fail-closed mirror.
  #checkFence(fence, jobId) {
    if (!fence || typeof fence !== "object") {
      fail("stale_fence", "a fence { jobId, nodeId, attemptId, fencingToken, leaseExpiresAt } is required");
    }
    if (fence.jobId !== jobId) {
      fail("stale_fence", `fence jobId ${JSON.stringify(fence.jobId ?? null)} does not match job ${jobId}`);
    }
    if (typeof fence.nodeId !== "string" || fence.nodeId.length === 0) {
      fail("stale_fence", "fence nodeId must be a non-empty string");
    }
    if (typeof fence.attemptId !== "string" || fence.attemptId.length === 0) {
      fail("stale_fence", "fence attemptId must be a non-empty string");
    }
    if (!Number.isInteger(fence.fencingToken) || fence.fencingToken < 1) {
      fail("stale_fence", "fence fencingToken must be a positive integer");
    }
    if (!Number.isFinite(fence.leaseExpiresAt)) {
      fail("stale_fence", "fence leaseExpiresAt is required; an unleased upload is never current");
    }
    if (this.#now() >= fence.leaseExpiresAt) {
      fail("stale_fence", `lease for job ${jobId} expired at ${fence.leaseExpiresAt} (now ${this.#now()}); the fence is no longer current`);
    }
  }

  #checkFenceBinding(manifest, fence) {
    const bound = manifest.fence;
    if (
      bound.nodeId !== fence.nodeId ||
      bound.attemptId !== fence.attemptId ||
      bound.fencingToken !== fence.fencingToken
    ) {
      fail(
        "stale_fence",
        `fence for job ${manifest.jobId} does not match the fence bound at staging ` +
        `(node ${bound.nodeId}, attempt ${bound.attemptId}, token ${bound.fencingToken})`,
      );
    }
  }

  #checkLeaderBinding(manifest, leaderId) {
    if (outboxLeaderSegment(manifest.leaderId) !== outboxLeaderSegment(leaderId)) {
      fail(
        "other_leader",
        `job ${manifest.jobId} was staged for leader ${manifest.leaderId}; leader ${leaderId} may not publish it`,
      );
    }
  }

  #loadManifest(jobId) {
    const path = this.#manifestPath(jobId);
    let stat = null;
    try { stat = lstatSync(path); } catch { return null; }
    if (stat.isSymbolicLink() || !stat.isFile()) {
      fail("symlink_rejected", `staging manifest for job ${jobId} is not a regular file`);
    }
    const canonical = canonicalPath(path);
    const stagingCanonical = canonicalPath(this.#stagingDir(jobId));
    if (
      canonical === null || stagingCanonical === null
      || !isUnder(stagingCanonical, canonical)
    ) {
      fail("symlink_rejected", `staging manifest for job ${jobId} resolves outside the outbox staging directory`);
    }
    let bytes;
    try {
      bytes = this.#readNoFollow(path, {
        cap: this.#maxBytes, capCode: "validation",
        expectedCanonical: canonical, expectedStat: stat, purpose: "manifest",
      });
    } catch (error) {
      if (error instanceof OutboxError) throw error;
      fail("validation", `staging manifest for job ${jobId} is unreadable`);
    }
    try {
      return JSON.parse(bytes.toString("utf8"));
    } catch {
      fail("validation", `staging manifest for job ${jobId} is unreadable`);
    }
  }

  #writeManifest(manifest) {
    const dir = this.#stagingDir(manifest.jobId);
    mkdirSync(dir, { recursive: true });
    const tmp = join(dir, `.manifest.tmp-${process.pid}-${++tmpCounter}`);
    writeFileSync(tmp, `${JSON.stringify(manifest, null, 2)}\n`, { flag: "wx" });
    renameSync(tmp, this.#manifestPath(manifest.jobId));
  }

  #newManifest(jobId, leaderId, fence) {
    const at = this.#now();
    return {
      version: 1,
      jobId,
      leaderId,
      fence: {
        nodeId: fence.nodeId,
        attemptId: fence.attemptId,
        fencingToken: fence.fencingToken,
      },
      status: "staged",
      artifacts: {},
      nextSeq: 1,
      createdAt: at,
      updatedAt: at,
      publishedAt: null,
      destination: null,
    };
  }

  #publicManifest(manifest, { deduplicated = false } = {}) {
    const jobDir = this.#stagingDir(manifest.jobId);
    return {
      jobId: manifest.jobId,
      leaderId: manifest.leaderId,
      fence: { ...manifest.fence },
      status: manifest.status,
      destination: manifest.destination,
      publishedAt: manifest.publishedAt,
      deduplicated,
      artifacts: Object.values(manifest.artifacts)
        .sort((a, b) => a.seq - b.seq)
        .map((entry) => ({
          ...entry,
          stagedRef: stagedArtifactRef(manifest.jobId, entry.kind),
          stagedPath: join(jobDir, entry.filename),
        })),
    };
  }

  /**
   * Inspect the staged (or published) manifest for a job, or null when
   * nothing was ever staged. Staged partials stay inspectable after a
   * failed publish or a lost lease; this reads only the outbox's own
   * staging tree.
   */
  inspect({ jobId } = {}) {
    assertSafeSegment(jobId, "jobId");
    const manifest = this.#loadManifest(jobId);
    if (!manifest) return null;
    const view = this.#publicManifest(manifest);
    view.artifacts = view.artifacts.map((entry) => ({
      ...entry,
      stagedExists: existsSync(entry.stagedPath),
    }));
    return view;
  }

  /**
   * The parsed agent-result outcome of the staged result for a job,
   * or null when there is none to publish: nothing staged, no result
   * artifact, a failed integrity record, or staged bytes that are
   * missing, swapped, or carry no readable outcome. The staged file
   * is re-read through the same no-follow, hash-bound descriptor
   * checks publication uses, so an unverifiable copy reads as invalid
   * evidence rather than as a result. Used by the pre-terminal hook
   * to decide whether a `worker_blocked`/`worker_failed` terminal may
   * publish its declared result (NOT-1753); publication itself still
   * re-validates everything before anything is renamed into place.
   */
  stagedResultOutcome({ jobId } = {}) {
    try {
      assertSafeSegment(jobId, "jobId");
      const manifest = this.#loadManifest(jobId);
      if (!manifest) return null;
      const entry = manifest.artifacts?.[RESULT_KIND];
      if (!entry || !entry.integrityOk) return null;
      const stagedDir = this.#stagingDir(jobId);
      const stagedPath = join(stagedDir, entry.filename);
      let stat;
      try { stat = lstatSync(stagedPath); } catch { return null; }
      if (stat.isSymbolicLink() || !stat.isFile()) return null;
      const expectedCanonical = canonicalPath(stagedPath);
      const stagingCanonical = canonicalPath(stagedDir);
      if (
        expectedCanonical === null || stagingCanonical === null
        || !isUnder(stagingCanonical, expectedCanonical)
      ) {
        return null;
      }
      let bytes;
      try {
        bytes = this.#readNoFollow(stagedPath, {
          cap: entry.sizeBytes, capCode: "integrity_mismatch",
          expectedCanonical, expectedStat: stat, purpose: "staged",
        });
      } catch { return null; }
      if (bytes.length !== entry.sizeBytes || sha256Hex(bytes) !== entry.sha256) return null;
      return parseAgentResultBlock(bytes.toString("utf8"));
    } catch {
      return null;
    }
  }

  // Open `path` once with no-follow semantics and read every byte from
  // that same descriptor after binding it to the caller's checks: the
  // descriptor must name a regular file, must be the same inode as the
  // pre-open `expectedStat` (a swap before open is rejected, a swap
  // after open cannot change the bytes), and its canonical location
  // must equal `expectedCanonical` (the location the caller authorized
  // — forbidden/briefs/allowed/staging boundaries are the caller's,
  // checked against that same canonical form). Reads are capped:
  // growth past `cap` fails `capCode` instead of returning oversized
  // bytes. Raw ENOENT from open propagates for the caller to map.
  #readNoFollow(path, { cap, capCode, expectedCanonical, expectedStat, purpose }) {
    this.#beforeFileOpen?.(path, purpose);
    let fd;
    try {
      fd = openSync(path, OPEN_FLAGS);
    } catch (error) {
      if (error?.code === "ELOOP") {
        fail("symlink_rejected", `refusing to follow a symlink: ${path}`);
      }
      throw error;
    }
    try {
      this.#afterFileOpen?.(fd, path, purpose);
      const stat = fstatSync(fd);
      if (!stat.isFile()) fail("validation", `not a regular file: ${path}`);
      // A multiply-linked inode can be reached through a pathname
      // outside every authorized boundary (e.g. hardlinked into an
      // allowed source root from a forbidden tree): canonical-path
      // checks cannot see the other names, so fail closed on nlink > 1.
      // Files the outbox itself writes (staged copies, manifests,
      // published bundles) always have exactly one link.
      if (stat.nlink > 1) {
        fail("forbidden_destination", `refusing to read a multiply-linked file (possible hardlink alias of a forbidden path): ${path}`);
      }
      if (stat.size > cap) {
        fail(capCode, `${path} is ${stat.size} bytes, over the ${cap}-byte limit`);
      }
      if (expectedStat && (stat.dev !== expectedStat.dev || stat.ino !== expectedStat.ino)) {
        fail("validation", `file changed while being read (inode changed): ${path}`);
      }
      const fdCanonical = fdCanonicalPath(fd);
      if (fdCanonical !== null) {
        if (fdCanonical !== expectedCanonical) {
          fail("forbidden_destination",
            `opened file resolves to ${fdCanonical}, not the authorized ${expectedCanonical}: ${path}`);
        }
      } else {
        // No /proc (non-Linux): bind by inode identity instead — the
        // pathname must still name the opened inode, never a symlink.
        let named = null;
        try { named = lstatSync(path); } catch { named = null; }
        if (named?.isSymbolicLink()) {
          fail("symlink_rejected", `refusing to follow a symlink: ${path}`);
        }
        if (!named || named.dev !== stat.dev || named.ino !== stat.ino) {
          fail("validation", `file changed while being read: ${path}`);
        }
      }
      const chunks = [];
      const scratch = Buffer.alloc(64 * 1024);
      let total = 0;
      for (;;) {
        // eslint-disable-next-line no-await-in-loop
        const count = readSync(fd, scratch, 0, scratch.length, null);
        if (count === 0) break;
        total += count;
        if (total > cap) {
          fail(capCode, `${path} exceeds the ${cap}-byte limit`);
        }
        chunks.push(Buffer.from(scratch.subarray(0, count)));
      }
      return Buffer.concat(chunks, total);
    } finally {
      closeSync(fd);
    }
  }

  // Validate an untrusted source path, then read it through a
  // no-follow descriptor bound to that validation: regular file, no
  // final symlink, size under cap, canonical location inside every
  // boundary (never a forbidden root, never the briefs tree, inside an
  // allowed source root when configured). The pre-open lstat only
  // selects the error code; the descriptor checks in #readNoFollow are
  // authoritative, so a producer swapping the pathname at any point
  // cannot redirect the read outside the authorized location.
  #readSource(sourcePath) {
    if (typeof sourcePath !== "string" || sourcePath.length === 0) {
      fail("validation", "sourcePath must be a non-empty string");
    }
    let stat;
    try {
      stat = lstatSync(sourcePath);
    } catch (error) {
      if (error?.code === "ENOENT") fail("source_missing", `source not found: ${sourcePath}`);
      throw error;
    }
    if (stat.isSymbolicLink()) {
      fail("symlink_rejected", `source is a symlink and is never followed: ${sourcePath}`);
    }
    if (!stat.isFile()) fail("validation", `source is not a regular file: ${sourcePath}`);
    if (stat.size > this.#maxBytes) {
      fail("artifact_too_large", `source is ${stat.size} bytes, over the ${this.#maxBytes}-byte outbox cap: ${sourcePath}`);
    }
    const canonical = canonicalPath(sourcePath);
    if (canonical === null) fail("unsafe_path", `source does not resolve (symlink cycle?): ${sourcePath}`);
    for (const root of this.#forbiddenRoots) {
      if (isUnder(root, canonical)) {
        fail("forbidden_destination", `source under forbidden root ${root} is never read: ${sourcePath}`);
      }
    }
    if (isUnder(this.#briefsRoot, canonical)) {
      fail("forbidden_destination", `source inside the briefs destination is never read back as an upload: ${sourcePath}`);
    }
    if (this.#allowedSourceRoots.length > 0 && !this.#allowedSourceRoots.some((root) => isUnder(root, canonical))) {
      fail("forbidden_destination", `source outside every allowed source root: ${sourcePath}`);
    }
    try {
      return this.#readNoFollow(sourcePath, {
        cap: this.#maxBytes, capCode: "artifact_too_large",
        expectedCanonical: canonical, expectedStat: stat, purpose: "source",
      });
    } catch (error) {
      if (error?.code === "ENOENT") fail("source_missing", `source not found: ${sourcePath}`);
      throw error;
    }
  }

  /**
   * Stage one artifact under the claim fence: copy its bytes verbatim
   * into the isolated outbox, sequence it per job, and record length
   * and SHA-256 (validated against any caller-declared values).
   * Re-staging identical bytes for a kind returns the first entry
   * (`deduplicated: true`); different bytes conflict. A declared
   * length/hash mismatch keeps the staged copy inspectable with
   * `integrityOk: false` and throws `integrity_mismatch` — publish
   * will refuse it.
   */
  stage({ jobId, leaderId, fence, kind, sourcePath, mediaType, sizeBytes, sha256, resultFileName } = {}) {
    assertSafeSegment(jobId, "jobId");
    leaderId = assertOutboxLeaderSegment(leaderId);
    if (!KIND_NAMES.has(kind)) {
      fail("validation", `kind must be one of ${[...KIND_NAMES].join(", ")}, got ${JSON.stringify(kind)}`);
    }
    this.#checkFence(fence, jobId);
    let manifest = this.#loadManifest(jobId);
    if (manifest) {
      this.#checkLeaderBinding(manifest, leaderId);
      this.#checkFenceBinding(manifest, fence);
    }
    const bytes = this.#readSource(sourcePath);
    const actual = { sha256: sha256Hex(bytes), sizeBytes: bytes.length };
    const declaredBad =
      (sizeBytes !== undefined && sizeBytes !== actual.sizeBytes) ||
      (sha256 !== undefined && sha256 !== actual.sha256);

    const existing = manifest?.artifacts?.[kind];
    if (existing) {
      if (existing.sha256 !== actual.sha256 || existing.sizeBytes !== actual.sizeBytes) {
        fail(
          "outbox_conflict",
          `job ${jobId} kind ${kind} already staged with different bytes ` +
          `(sha256 ${existing.sha256}); refusing to replace a sequenced artifact`,
        );
      }
      if (declaredBad) {
        fail("integrity_mismatch", `declared length/hash does not match source bytes for job ${jobId} kind ${kind}`);
      }
      return { ...existing, stagedRef: stagedArtifactRef(jobId, kind), deduplicated: true };
    }

    if (!manifest) manifest = this.#newManifest(jobId, leaderId, fence);
    const { filename } = OUTBOX_ARTIFACT_KINDS[kind];
    const dir = this.#stagingDir(jobId);
    mkdirSync(dir, { recursive: true });
    const tmp = join(dir, `.${filename}.tmp-${process.pid}-${++tmpCounter}`);
    writeFileSync(tmp, bytes, { flag: "wx" });
    renameSync(tmp, join(dir, filename));

    const entry = {
      kind,
      seq: manifest.nextSeq,
      filename,
      mediaType: mediaType ?? OUTBOX_ARTIFACT_KINDS[kind].mediaType,
      sha256: actual.sha256,
      sizeBytes: actual.sizeBytes,
      integrityOk: !declaredBad,
      stagedAt: this.#now(),
      // The job's declared name for this result (`result.path` /
      // `outboxReturn.resultFileName`), so the owner can file the
      // published bytes under their own name even when the result
      // carries no readable agent-result block to name it.
      ...(kind === RESULT_KIND && isSafeRelativeName(resultFileName) ? { resultFileName } : {}),
    };
    manifest.artifacts[kind] = entry;
    manifest.nextSeq += 1;
    manifest.updatedAt = this.#now();
    this.#writeManifest(manifest);

    if (declaredBad) {
      fail(
        "integrity_mismatch",
        `declared ${sizeBytes !== undefined ? `sizeBytes=${sizeBytes}` : ""}` +
        `${sizeBytes !== undefined && sha256 !== undefined ? " " : ""}` +
        `${sha256 !== undefined ? `sha256=${sha256}` : ""} does not match actual ` +
        `sizeBytes=${actual.sizeBytes} sha256=${actual.sha256} for job ${jobId} kind ${kind}; ` +
        `the staged copy is retained inspectable but will not publish`,
      );
    }
    return { ...entry, stagedRef: stagedArtifactRef(jobId, kind), deduplicated: false };
  }

  // Every existing component of `path` at-or-below `base` must be a real
  // directory, never a symlink (an untrusted swap must not redirect the
  // atomic publish outside the authorized tree).
  #checkDirComponents(base, path) {
    let current = base;
    const parts = path.slice(base.length).split(sep).filter(Boolean);
    for (const part of parts) {
      current = join(current, part);
      let stat = null;
      try { stat = lstatSync(current); } catch { stat = null; }
      if (stat?.isSymbolicLink()) fail("symlink_rejected", `destination component is a symlink: ${current}`);
      if (stat && !stat.isDirectory()) fail("forbidden_destination", `destination component is not a directory: ${current}`);
    }
  }

  #destManifest(destDir) {
    const path = join(destDir, "manifest.json");
    let stat = null;
    try { stat = lstatSync(destDir); } catch { return null; }
    if (stat.isSymbolicLink() || !stat.isDirectory()) return null;
    try { stat = lstatSync(path); } catch { return null; }
    if (stat.isSymbolicLink() || !stat.isFile()) {
      fail("symlink_rejected", `published manifest is not a regular file: ${path}`);
    }
    const canonical = canonicalPath(path);
    if (canonical === null || !isUnder(this.#briefsRoot, canonical)) {
      fail("forbidden_destination", `published manifest escapes the authorized briefs root: ${path}`);
    }
    let bytes;
    try {
      bytes = this.#readNoFollow(path, {
        cap: this.#maxBytes, capCode: "validation",
        expectedCanonical: canonical, expectedStat: stat, purpose: "manifest",
      });
    } catch (error) {
      if (error instanceof OutboxError) throw error;
      fail("validation", `published manifest is unreadable: ${path}`);
    }
    try {
      return JSON.parse(bytes.toString("utf8"));
    } catch {
      fail("validation", `published manifest is unreadable: ${path}`);
    }
  }

  // Verify an already-read destination manifest (`published`, from
  // #destManifest) against the expected bundle identity and every
  // actual artifact file beside it. Destination manifests are
  // untrusted input: matching length/hash claims in the manifest JSON
  // prove nothing about the files next to it — a precreated manifest,
  // or a result removed or tampered with after the rename but before
  // restart recovery, must never deduplicate, be adopted as a
  // concurrent winner, or report recovery success (which would
  // release the held success callback with no valid required result).
  // Identity mismatches (job, leader, fence, status, destination, the
  // exact artifact set, or any claimed length/hash) fail
  // `outbox_conflict`; a missing, tampered, or oversized actual
  // artifact fails `integrity_mismatch` (a symlinked artifact fails
  // `symlink_rejected`). Every artifact is read through a no-follow
  // descriptor bound to its canonical location inside the destination
  // and to the expected length/hash, exactly like staged revalidation
  // at publish.
  #verifyPublishedBundle(destDir, { jobId, leaderId, fence, expectedEntries }, published) {
    const conflict = (detail) => fail(
      "outbox_conflict",
      `job ${jobId} already published under leader ${leaderId} ${detail}; refusing to trust the destination manifest`,
    );
    if (!published || typeof published !== "object") conflict("has no readable manifest");
    if (published.version !== 1) conflict("has an unsupported manifest version");
    if (published.jobId !== jobId) conflict(`names job ${JSON.stringify(published.jobId ?? null)}`);
    if (outboxLeaderSegment(published.leaderId) !== outboxLeaderSegment(leaderId)) conflict(`names leader ${JSON.stringify(published.leaderId ?? null)}`);
    if (published.status !== "published") {
      conflict(`is not marked published (status ${JSON.stringify(published.status ?? null)})`);
    }
    if (published.destination !== destDir) {
      conflict(`names destination ${JSON.stringify(published.destination ?? null)}`);
    }
    if (fence) {
      const publishedFence = published.fence;
      if (
        !publishedFence || typeof publishedFence !== "object"
        || publishedFence.nodeId !== fence.nodeId
        || publishedFence.attemptId !== fence.attemptId
        || publishedFence.fencingToken !== fence.fencingToken
      ) {
        conflict("names a different fence");
      }
    }
    const publishedArtifacts = published.artifacts;
    if (
      !publishedArtifacts || typeof publishedArtifacts !== "object"
      || Array.isArray(publishedArtifacts)
    ) {
      conflict("has no artifact table");
    }
    const expectedKinds = expectedEntries.map((entry) => entry.kind);
    if (
      Object.keys(publishedArtifacts).length !== expectedKinds.length
      || !expectedKinds.every((kind) => Object.hasOwn(publishedArtifacts, kind))
    ) {
      conflict("covers a different artifact set");
    }
    for (const entry of expectedEntries) {
      const claimed = publishedArtifacts[entry.kind];
      if (
        !claimed || typeof claimed !== "object"
        || claimed.kind !== entry.kind
        || claimed.filename !== entry.filename
        || claimed.sha256 !== entry.sha256
        || claimed.sizeBytes !== entry.sizeBytes
      ) {
        conflict(`claims different ${entry.kind} bytes`);
      }
    }
    // Identity claims check out; now prove every artifact file beside
    // the manifest is really there and really those bytes.
    let destStat;
    try {
      destStat = lstatSync(destDir);
    } catch {
      fail("integrity_mismatch", `published bundle for job ${jobId} is missing from the destination`);
    }
    if (destStat.isSymbolicLink()) {
      fail("symlink_rejected", `published destination for job ${jobId} is a symlink: ${destDir}`);
    }
    if (!destStat.isDirectory()) {
      fail("validation", `published destination for job ${jobId} is not a directory: ${destDir}`);
    }
    const destCanonical = canonicalPath(destDir);
    if (destCanonical === null || !isUnder(this.#briefsRoot, destCanonical)) {
      fail("forbidden_destination", `published destination for job ${jobId} escapes the authorized briefs root: ${destDir}`);
    }
    for (const entry of expectedEntries) {
      const publishedPath = join(destDir, entry.filename);
      let stat;
      try {
        stat = lstatSync(publishedPath);
      } catch {
        fail("integrity_mismatch", `published ${entry.kind} for job ${jobId} is missing from the destination`);
      }
      if (stat.isSymbolicLink()) {
        fail("symlink_rejected", `published ${entry.kind} for job ${jobId} is a symlink: ${publishedPath}`);
      }
      if (!stat.isFile()) {
        fail("validation", `published ${entry.kind} for job ${jobId} is not a regular file: ${publishedPath}`);
      }
      const expectedCanonical = canonicalPath(publishedPath);
      if (expectedCanonical === null || !isUnder(destCanonical, expectedCanonical)) {
        fail("symlink_rejected", `published ${entry.kind} for job ${jobId} resolves outside its destination directory`);
      }
      let bytes;
      try {
        bytes = this.#readNoFollow(publishedPath, {
          cap: entry.sizeBytes, capCode: "integrity_mismatch",
          expectedCanonical, expectedStat: stat, purpose: "published",
        });
      } catch (error) {
        if (error?.code === "ENOENT") {
          fail("integrity_mismatch", `published ${entry.kind} for job ${jobId} is missing from the destination`);
        }
        throw error;
      }
      if (bytes.length !== entry.sizeBytes || sha256Hex(bytes) !== entry.sha256) {
        fail("integrity_mismatch", `published ${entry.kind} for job ${jobId} no longer matches its recorded length/hash`);
      }
    }
    return published;
  }

  // The authorized destination for a bundle must stay inside the
  // briefs root: never under a forbidden root, never through a
  // symlinked component, never escaping by canonicalization.
  #checkDestination(leaderDir, destDir) {
    for (const root of this.#forbiddenRoots) {
      if (isUnder(root, destDir) || isUnder(root, leaderDir)) {
        fail("forbidden_destination", `destination under forbidden root ${root} is never published into`);
      }
    }
    this.#checkDirComponents(this.#briefsRoot, leaderDir);
    this.#checkDirComponents(this.#briefsRoot, destDir);
    const destCanonical = canonicalPath(destDir);
    if (destCanonical === null || !isUnder(this.#briefsRoot, destCanonical)) {
      fail("forbidden_destination", `destination escapes the authorized briefs root: ${destDir}`);
    }
  }

  // Validate a publish request end to end (segments, fence, leader and
  // fence bindings, required/integrity state, destination) without
  // writing anything. Shared by publish() and preparePublish().
  #publishContext({ jobId, leaderId, fence, requiredKinds = [RESULT_KIND], terminal } = {}) {
    assertSafeSegment(jobId, "jobId");
    leaderId = assertOutboxLeaderSegment(leaderId);
    if (!Array.isArray(requiredKinds) || requiredKinds.some((k) => !KIND_NAMES.has(k))) {
      fail("validation", `requiredKinds must be a subset of ${[...KIND_NAMES].join(", ")}`);
    }
    this.#checkFence(fence, jobId);
    const manifest = this.#loadManifest(jobId);
    if (!manifest) {
      fail(requiredKinds.includes(RESULT_KIND) ? "result_missing" : "artifact_missing",
        `no staged artifacts for job ${jobId}; required result is missing`);
    }
    this.#checkLeaderBinding(manifest, leaderId);
    this.#checkFenceBinding(manifest, fence);

    for (const kind of requiredKinds) {
      const entry = manifest.artifacts[kind];
      if (!entry) {
        fail(kind === RESULT_KIND ? "result_missing" : "artifact_missing",
          `required ${kind} artifact missing for job ${jobId}; staged partials remain inspectable`);
      }
      if (!entry.integrityOk) {
        fail("integrity_mismatch", `staged ${kind} for job ${jobId} failed its declared length/hash check and will not publish`);
      }
    }
    for (const entry of Object.values(manifest.artifacts)) {
      if (!entry.integrityOk) {
        fail("integrity_mismatch", `staged ${entry.kind} for job ${jobId} failed its declared length/hash check and will not publish`);
      }
    }

    const leaderDir = join(this.#briefsRoot, leaderId);
    const destDir = join(leaderDir, jobId);
    this.#checkDestination(leaderDir, destDir);
    // Record the terminal this bundle is published for in the staging
    // manifest (not only the temp bundle) so a crash-recovery
    // re-prepare writes the same published manifest.
    const shapedTerminal = shapeTerminal(terminal);
    if (shapedTerminal && manifest.status !== "published"
      && JSON.stringify(manifest.terminal ?? null) !== JSON.stringify(shapedTerminal)) {
      manifest.terminal = shapedTerminal;
      manifest.updatedAt = this.#now();
      this.#writeManifest(manifest);
    }
    return { jobId, leaderId, fence, requiredKinds, manifest, leaderDir, destDir };
  }

  // Write the validated bundle to a hidden temp directory beside its
  // destination (manifest last inside it) WITHOUT renaming it into
  // place: nothing is visible at the destination until #finalizeBundle
  // runs. An already-published identical bundle short-circuits to a
  // deduplicated prepare; different published bytes conflict here,
  // before anything is written.
  #prepareBundle(ctx) {
    const { jobId, leaderId, manifest, leaderDir, destDir } = ctx;

    // Already published? Only a destination whose manifest identity
    // AND every actual artifact verify against the staged entries
    // deduplicates; different claimed bytes conflict, and missing or
    // tampered artifacts fail integrity — either way nothing is
    // rewritten and no success is reported for unverified files.
    const published = this.#destManifest(destDir);
    if (published) {
      this.#verifyPublishedBundle(destDir, {
        jobId, leaderId, fence: manifest.fence,
        expectedEntries: Object.values(manifest.artifacts).sort((a, b) => a.seq - b.seq),
      }, published);
      return { ...ctx, deduplicated: true, published };
    }

    // Re-validate every staged file before writing anything anywhere.
    // Each file is read through a no-follow descriptor bound to its
    // recorded length/hash and to the staging directory, so a staged
    // pathname swapped for a symlink (or another file) — before or
    // after the check — can never substitute unvalidated bytes.
    const stagedDir = this.#stagingDir(jobId);
    const stagingCanonical = canonicalPath(stagedDir);
    const entries = Object.values(manifest.artifacts).sort((a, b) => a.seq - b.seq);
    const buffers = new Map();
    for (const entry of entries) {
      const stagedPath = join(stagedDir, entry.filename);
      let stat;
      try {
        stat = lstatSync(stagedPath);
      } catch {
        fail("artifact_missing", `staged ${entry.kind} for job ${jobId} is missing from the outbox`);
      }
      if (stat.isSymbolicLink()) fail("symlink_rejected", `staged ${entry.kind} for job ${jobId} was replaced by a symlink`);
      if (!stat.isFile()) fail("validation", `staged ${entry.kind} for job ${jobId} is not a regular file`);
      const expectedCanonical = canonicalPath(stagedPath);
      if (
        expectedCanonical === null || stagingCanonical === null
        || !isUnder(stagingCanonical, expectedCanonical)
      ) {
        fail("symlink_rejected", `staged ${entry.kind} for job ${jobId} resolves outside the outbox staging directory`);
      }
      let bytes;
      try {
        bytes = this.#readNoFollow(stagedPath, {
          cap: entry.sizeBytes, capCode: "integrity_mismatch",
          expectedCanonical, expectedStat: stat, purpose: "staged",
        });
      } catch (error) {
        if (error?.code === "ENOENT") {
          fail("artifact_missing", `staged ${entry.kind} for job ${jobId} is missing from the outbox`);
        }
        throw error;
      }
      if (bytes.length !== entry.sizeBytes || sha256Hex(bytes) !== entry.sha256) {
        fail("integrity_mismatch", `staged ${entry.kind} for job ${jobId} no longer matches its recorded length/hash`);
      }
      buffers.set(entry.kind, bytes);
    }

    const at = this.#now();
    const bundleManifest = {
      version: 1,
      jobId,
      leaderId,
      fence: { ...manifest.fence },
      status: "published",
      artifacts: Object.fromEntries(entries.map((entry) => [entry.kind, {
        kind: entry.kind,
        seq: entry.seq,
        filename: entry.filename,
        mediaType: entry.mediaType,
        sha256: entry.sha256,
        sizeBytes: entry.sizeBytes,
        ...(typeof entry.resultFileName === "string" ? { resultFileName: entry.resultFileName } : {}),
      }])),
      // How the run ended, so a reader of the bundle alone can tell a
      // completed result from one returned with a failed terminal.
      ...(manifest.terminal ? { terminal: { ...manifest.terminal } } : {}),
      publishedAt: at,
      destination: destDir,
    };
    mkdirSync(leaderDir, { recursive: true });
    this.#checkDirComponents(this.#briefsRoot, destDir);
    const bundleDir = join(leaderDir, `.publish-${jobId}-${process.pid}-${++tmpCounter}`);
    try {
      mkdirSync(bundleDir);
      for (const entry of entries) {
        writeFileSync(join(bundleDir, entry.filename), buffers.get(entry.kind), { flag: "wx" });
      }
      // Manifest last: a destination without it is not a published bundle.
      writeFileSync(join(bundleDir, "manifest.json"), `${JSON.stringify(bundleManifest, null, 2)}\n`, { flag: "wx" });
    } catch (error) {
      try { rmSync(bundleDir, { recursive: true, force: true }); } catch { /* retained for inspection */ }
      throw error;
    }
    return { ...ctx, deduplicated: false, bundleDir, entries, at };
  }

  // Rename a prepared bundle into its authorized destination (or adopt
  // an identical concurrent winner) and mark the staging manifest
  // published. The destination is re-validated first: a symlink
  // swapped in while the bundle was prepared must not redirect the
  // rename outside the authorized tree.
  #finalizeBundle(prepared) {
    const { manifest, leaderDir, destDir, jobId, leaderId } = prepared;
    if (prepared.deduplicated) {
      // Re-verify at finalize time against a fresh manifest read:
      // artifacts removed, tampered, or swapped between prepare and
      // commit must not finalize as published.
      const published = this.#destManifest(destDir);
      if (!published) {
        fail("integrity_mismatch", `published bundle for job ${jobId} disappeared before it could be verified`);
      }
      this.#verifyPublishedBundle(destDir, {
        jobId, leaderId, fence: manifest.fence,
        expectedEntries: Object.values(manifest.artifacts).sort((a, b) => a.seq - b.seq),
      }, published);
      manifest.status = "published";
      manifest.destination = destDir;
      manifest.publishedAt = published.publishedAt ?? manifest.publishedAt ?? this.#now();
      manifest.updatedAt = this.#now();
      this.#writeManifest(manifest);
      return this.#publicManifest(manifest, { deduplicated: true });
    }
    const adoptWinner = (winner) => {
      this.#abortBundle(prepared);
      manifest.status = "published";
      manifest.destination = destDir;
      manifest.publishedAt = winner.publishedAt ?? prepared.at;
      manifest.updatedAt = this.#now();
      this.#writeManifest(manifest);
      return this.#publicManifest(manifest, { deduplicated: true });
    };
    try {
      this.#checkDestination(leaderDir, destDir);
      const existing = this.#destManifest(destDir);
      if (existing) {
        this.#verifyPublishedBundle(destDir, {
          jobId, leaderId, fence: manifest.fence, expectedEntries: prepared.entries,
        }, existing);
        return adoptWinner(existing);
      }
      renameSync(prepared.bundleDir, destDir);
    } catch (error) {
      // A concurrent duplicate publish may have won the rename race:
      // a verified identical destination deduplicates instead of
      // failing; an unverifiable one (different claimed bytes, or
      // missing/tampered artifacts) is never adopted.
      let winner = null;
      try { winner = this.#destManifest(destDir); } catch { winner = null; }
      if (winner) {
        try {
          this.#verifyPublishedBundle(destDir, {
            jobId, leaderId, fence: manifest.fence, expectedEntries: prepared.entries,
          }, winner);
          return adoptWinner(winner);
        } catch { /* fall through: abort and surface the original error */ }
      }
      this.#abortBundle(prepared);
      throw error;
    }
    manifest.status = "published";
    manifest.destination = destDir;
    manifest.publishedAt = prepared.at;
    manifest.updatedAt = prepared.at;
    this.#writeManifest(manifest);
    return this.#publicManifest(manifest);
  }

  // Drop a prepared bundle without publishing: the staged copies stay
  // inspectable, only the hidden temp bundle beside the destination
  // goes. Best-effort and idempotent.
  #abortBundle(prepared) {
    if (!prepared || prepared.deduplicated || !prepared.bundleDir) return;
    try { rmSync(prepared.bundleDir, { recursive: true, force: true }); } catch { /* best effort */ }
  }

  /**
   * Atomically publish the staged bundle for a job to
   * `<briefsRoot>/<leaderSegment>/<jobId>/` (leader segment derived
   * from the owner via `outboxLeaderSegment`): prepare the validated temp
   * bundle and immediately commit (rename) it into place.
   * Re-publishing an identical bundle deduplicates without rewriting;
   * different published bytes conflict.
   */
  publish(args = {}) {
    const prepared = this.preparePublish(args);
    try {
      return prepared.commit();
    } catch (error) {
      prepared.abort();
      throw error;
    }
  }

  /**
   * Prepare a bundle for deferred publication: validate and write the
   * temp bundle beside the destination, but rename nothing yet. The
   * returned handle's `commit()` atomically renames it into place
   * (or deduplicates against an identical published bundle) and
   * marks the staging manifest published; `abort()` deletes the temp
   * bundle and leaves only the inspectable staged copies. Both are
   * idempotent, and committing an aborted handle fails. The
   * dispatcher's pre-terminal hook registers commit/abort so the
   * rename happens only after the terminal transaction commits.
   */
  preparePublish(args = {}) {
    let prepared = this.#prepareBundle(this.#publishContext(args));
    // Context for re-preparing a fresh temp bundle if a commit attempt
    // fails after its temp bundle was aborted: the handle stays
    // committable so the dispatcher's held-callback recovery can retry
    // the rename once the destination is repaired.
    const publishCtx = {
      jobId: prepared.jobId, leaderId: prepared.leaderId,
      manifest: prepared.manifest, leaderDir: prepared.leaderDir, destDir: prepared.destDir,
    };
    let settled = null;
    let aborted = false;
    // Durable recovery descriptor: persisted by the dispatcher in the
    // terminal transaction (with the callback row held) so a crash
    // between the rename in commit() and callback activation can be
    // finished by recoverPublication() after a restart. Contains no
    // secrets and no user bytes — identity, destination, fence token,
    // and per-kind length/hash only.
    const descriptor = {
      kind: "outbox_bundle",
      version: 1,
      jobId: prepared.jobId,
      leaderId: prepared.leaderId,
      destDir: prepared.destDir,
      fencingToken: prepared.manifest.fence.fencingToken,
      entries: Object.values(prepared.manifest.artifacts)
        .sort((a, b) => a.seq - b.seq)
        .map((entry) => ({
          kind: entry.kind,
          filename: entry.filename,
          sha256: entry.sha256,
          sizeBytes: entry.sizeBytes,
        })),
    };
    return {
      jobId: prepared.jobId,
      leaderId: prepared.leaderId,
      destination: prepared.destDir,
      deduplicated: prepared.deduplicated,
      descriptor,
      artifacts: Object.values(prepared.manifest.artifacts)
        .sort((a, b) => a.seq - b.seq)
        .map((entry) => ({ ...entry })),
      commit: () => {
        if (settled) return settled;
        if (aborted) {
          fail("validation", `prepared bundle for job ${prepared.jobId} was already aborted; prepare a new publish`);
        }
        // A previous commit attempt that failed in #finalizeBundle
        // aborted its temp bundle; re-prepare a fresh one (re-validating
        // staged files and destination) before retrying the rename.
        if (!prepared.deduplicated && prepared.bundleDir && !existsSync(prepared.bundleDir)) {
          prepared = this.#prepareBundle(publishCtx);
        }
        settled = this.#finalizeBundle(prepared);
        return settled;
      },
      abort: () => {
        if (settled || aborted) return;
        aborted = true;
        this.#abortBundle(prepared);
      },
    };
  }

  /**
   * Finish (or verify) a deferred publication from its durable
   * descriptor — the dispatcher's crash-recovery entry point, wired as
   * `recoverDeferredPublication` via `createOutboxPublicationRecoverer`.
   * The descriptor (persisted in the terminal transaction beside the
   * held callback row) must match the staged manifest exactly: leader,
   * fence token, and every sequenced entry's kind/filename/length/hash.
   * The destination is then re-validated and the bundle published from
   * the staged copies (descriptor-verified, descriptor-read) exactly as
   * `publish()` would — an already-renamed identical bundle verifies
   * true without rewriting, a never-renamed one is renamed now.
   * Returns true only when the bundle is durable at the destination;
   * any mismatch or validation failure returns false (fail closed: the
   * dispatcher keeps the callback held). Lease currency is deliberately
   * not re-checked: authorization was established by the terminal
   * compare-and-swap that persisted the descriptor.
   */
  recoverPublication(descriptor) {
    try {
      if (!descriptor || descriptor.kind !== "outbox_bundle" || descriptor.version !== 1) {
        return false;
      }
      const { jobId, destDir } = descriptor;
      const leaderId = assertOutboxLeaderSegment(descriptor.leaderId);
      assertSafeSegment(jobId, "jobId");
      const leaderDir = join(this.#briefsRoot, leaderId);
      if (destDir !== join(leaderDir, jobId)) return false;
      const manifest = this.#loadManifest(jobId);
      if (!manifest || outboxLeaderSegment(manifest.leaderId) !== leaderId) return false;
      if (descriptor.fencingToken !== manifest.fence?.fencingToken) return false;
      const entries = Object.values(manifest.artifacts ?? {}).sort((a, b) => a.seq - b.seq);
      const descEntries = Array.isArray(descriptor.entries) ? descriptor.entries : null;
      if (!descEntries || descEntries.length !== entries.length) return false;
      const sameEntries = entries.every((entry, i) => {
        const desc = descEntries[i];
        return desc !== null && typeof desc === "object"
          && desc.kind === entry.kind
          && desc.filename === entry.filename
          && desc.sha256 === entry.sha256
          && desc.sizeBytes === entry.sizeBytes;
      });
      if (!sameEntries) return false;
      this.#checkDestination(leaderDir, destDir);
      const prepared = this.#prepareBundle({ jobId, leaderId, manifest, leaderDir, destDir });
      this.#finalizeBundle(prepared);
      return true;
    } catch {
      return false;
    }
  }
}

export function createFencedOutbox(options) {
  return new FencedOutbox(options);
}

/**
 * Adapt an outbox to the dispatcher's `preTerminalHook`: on a worker
 * completion in a terminal status, publish the staged bundle (required
 * result by default) under the completion's fence and the job owner's
 * leader id. A `completed` completion publishes exactly as before (a
 * publish rejection withholds its terminal record). A `failed`
 * completion publishes only when it is a valid declared worker result:
 * the job declares `result.path`, the failure code is
 * `worker_blocked`/`worker_failed`, and the staged result bytes parse
 * to the matching `blocked`/`failed` agent-result outcome carrying
 * the summary the terminal carries — the node stages a snapshot of
 * the exact `result.path` bytes it read to decide those failures, so
 * this binds publication to the deciding bytes, never to a
 * same-outcome decoy staged under `outboxReturn.resultFileName` or a
 * same-summary rewrite during transcript staging. The leader wakes on the failure and
 * reads that original result (and its manifest) from the briefs
 * bundle while the terminal stays failed with the same code and
 * summary. Any other `failed` completion of a job declaring
 * `result.path` (`result_invalid`, `adapter_exit`, a timeout, …)
 * publishes when the staged result is recorded under exactly that
 * declared name: the worker's file is returned to its owner whatever
 * the outcome. A missing/mismatched staged result, a job without
 * `result.path`, and a cancellation publish nothing and are skipped —
 * the terminal commits and its staged partials stay inspectable. The
 * published manifest records the terminal (`terminal: { status,
 * failureCode }`). A publish rejection on the
 * completed path throws out of the hook, which withholds the
 * dispatcher's terminal commit (and its callback outbox row)
 * entirely; on the blocked/failed path a missing/invalid-evidence
 * rejection likewise skips publication instead of withholding the
 * failed terminal.
 *
 * The bundle is only *prepared* here (temp dir beside the destination)
 * and its rename into place is deferred: the prepared handle is
 * registered via `ctx.deferPublication` (and returned, for hooks that
 * wrap this one) so the dispatcher renames it only after the terminal
 * transaction commits under the same owner/fence, and aborts it —
 * deleting the temp bundle, publishing nothing — when that transaction
 * fails for any reason (owner transfer, cancel, lease loss/expiry
 * landing while the hook ran). The registration carries the bundle's
 * durable recovery descriptor, which the dispatcher persists with the
 * held callback row; `createOutboxPublicationRecoverer` finishes the
 * publication after a crash between rename and activation. An outbox
 * double without `preparePublish` falls back to publishing directly in
 * the hook.
 */
export function createOutboxPreTerminalHook(outbox, { requiredKinds = [RESULT_KIND] } = {}) {
  if (!outbox || typeof outbox.publish !== "function") {
    throw new TypeError("createOutboxPreTerminalHook requires an outbox with publish()");
  }
  return async (ctx) => {
    if (!ctx) return null;
    // NOT-1753: completed completions publish as before. A failed
    // completion publishes only its valid declared blocked/failed
    // result (see above); everything else is skipped here so its
    // terminal commits unpublished.
    let failedResultOutcome = null;
    if (ctx.status !== "completed") {
      if (ctx.status !== "failed" || !requiredKinds.includes(RESULT_KIND)) return null;
      const resultPath = declaredResultPath(ctx.job);
      if (!resultPath) return null;
      const expectedOutcome = WORKER_RESULT_FAILURE_OUTCOMES[completionFailureCode(ctx)];
      if (!expectedOutcome) {
        // Any other failed ending (result_invalid, adapter_exit, a
        // timeout, …): the worker's result file is still the owner's
        // to read, so it is returned whenever the node staged the
        // declared `result.path` file. Bound by name — the staged
        // result must be recorded under exactly `result.path` — so a
        // different file staged for inspection never publishes as
        // the result. Nothing staged, or an outbox that cannot say
        // what was staged, publishes nothing.
        let stagedName = null;
        try {
          const view = typeof outbox.inspect === "function" ? outbox.inspect({ jobId: ctx.jobId }) : null;
          const entry = view?.artifacts?.find((a) => a.kind === RESULT_KIND);
          if (entry && entry.stagedExists !== false && entry.integrityOk !== false) {
            stagedName = entry.resultFileName ?? null;
          }
        } catch { stagedName = null; }
        if (stagedName !== resultPath) return null;
      }
      let stagedOutcome;
      if (!expectedOutcome) {
        stagedOutcome = undefined;
      } else if (typeof outbox.stagedResultOutcome === "function") {
        stagedOutcome = outbox.stagedResultOutcome({ jobId: ctx.jobId });
      } else if (typeof outbox.inspect === "function") {
        stagedOutcome = null;
        try {
          const view = outbox.inspect({ jobId: ctx.jobId });
          const entry = view?.artifacts?.find((a) => a.kind === RESULT_KIND);
          if (
            entry && entry.stagedExists !== false && entry.integrityOk !== false
            && typeof entry.stagedPath === "string"
          ) {
            stagedOutcome = parseAgentResultBlock(readFileSync(entry.stagedPath, "utf8"));
          }
        } catch { stagedOutcome = null; }
      }
      // `undefined` means the outbox double exposes no way to inspect
      // staged evidence: the node's own outcome read already produced
      // this failure code, so fall through and let publication's
      // integrity checks decide.
      if (stagedOutcome !== undefined && (stagedOutcome === null || stagedOutcome.outcome !== expectedOutcome)) {
        return null;
      }
      // NOT-1753 repair: bind publication to the result used to
      // decide the outcome. `result.path` and
      // `outboxReturn.resultFileName` are accepted independently and
      // the node stages resultFileName for ordinary runs, so a staged
      // result from the other file (a decoy result.json beside the
      // deciding verdict.json) can carry the same outcome word. The
      // node puts the deciding result's summary verbatim in the
      // failure reason, so when the terminal carries a meaningful
      // summary the staged bytes must carry that same summary
      // verbatim — including any `worker_blocked:`/`worker_failed:`
      // prefix the summary itself starts with (reason truncation
      // at 500 chars mirrors the node's) — otherwise these are not
      // the deciding bytes and nothing publishes.
      if (stagedOutcome !== undefined && stagedOutcome !== null) {
        const expectedSummary = completionFailureSummary(ctx, expectedOutcome);
        if (expectedSummary !== null) {
          const stagedSummary = stagedOutcome.summary;
          if (
            typeof stagedSummary !== "string"
            || stagedSummary.slice(0, 500) !== expectedSummary.slice(0, 500)
          ) {
            return null;
          }
        }
      }
      failedResultOutcome = expectedOutcome ?? "returned";
    }
    const rawLeaderId = ctx.ownerId ?? ctx.leaderId;
    const request = {
      jobId: ctx.jobId,
      // Map the job owner (`leader:<name>`) to its safe folder segment
      // (`<name>`) before handing it to the outbox; the outbox applies
      // the same mapping, so this also holds for outbox doubles.
      leaderId: rawLeaderId == null ? rawLeaderId : assertOutboxLeaderSegment(rawLeaderId),
      fence: {
        jobId: ctx.jobId,
        nodeId: ctx.nodeId,
        attemptId: ctx.attemptId,
        fencingToken: ctx.fencingToken,
        leaseExpiresAt: ctx.leaseExpiresAt,
      },
      requiredKinds,
      terminal: {
        status: ctx.status,
        failureCode: ctx.status === "failed" ? completionFailureCode(ctx) : null,
      },
    };
    try {
      if (typeof outbox.preparePublish !== "function") {
        return outbox.publish(request);
      }
      const prepared = outbox.preparePublish(request);
      if (typeof ctx.deferPublication === "function") {
        ctx.deferPublication({
          commit: () => prepared.commit(),
          abort: () => prepared.abort(),
          handle: prepared,
          descriptor: prepared.descriptor ?? null,
        });
      }
      return prepared;
    } catch (error) {
      // Blocked/failed path only: missing or unverifiable staged
      // evidence skips publication (the failed terminal still
      // commits); fence/leader/destination rejections still throw.
      // The completed path keeps withholding its terminal on any
      // rejection, exactly as before.
      if (
        failedResultOutcome !== null
        && ["result_missing", "artifact_missing", "integrity_mismatch"].includes(error?.code)
      ) {
        return null;
      }
      throw error;
    }
  };
}

/**
 * Adapt an outbox to the dispatcher's `recoverDeferredPublication`
 * option: verify/complete a persisted outbox_bundle descriptor (see
 * `FencedOutbox#recoverPublication`). Wire it alongside the
 * pre-terminal hook so held callbacks recover after a crash between
 * filesystem publication and callback activation.
 */
export function createOutboxPublicationRecoverer(outbox) {
  if (!outbox || typeof outbox.recoverPublication !== "function") {
    throw new TypeError("createOutboxPublicationRecoverer requires an outbox with recoverPublication()");
  }
  return async (descriptor) => outbox.recoverPublication(descriptor);
}
