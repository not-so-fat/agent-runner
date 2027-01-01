// Disposable GitHub workspaces with per-run credentials.
//
// A code job names its repository work in `job.workspace`:
//   workspace.repository  "owner/repo" (or the equivalent
//                         https://github.com/owner/repo[.git] URL)
//   workspace.ref         exact branch the grant is scoped to
//                         ("main" or "refs/heads/main")
//   workspace.sha         optional expected commit (40-hex); when
//                         present the checkout is verified against it
//
// `WorkspacePreparer.prepare(job)` asks the injected credential
// provider — one short-lived credential per job grant (NOT-1289) — for
// exactly that repository and ref, validates the returned scope before
// any git runs, then clones directly on this node into an isolated
// per-run scratch directory. The token is passed only through the
// environment of the git child processes (an askpass helper inside
// the scratch dir reads it from there): it never appears in argv, the
// remote URL, emitted events, or retained config, and the child gets
// an isolated HOME/gitconfig with credential helpers disabled, so no
// shared home mount or owner credential can leak in — or fall back to
// when the per-run grant fails. The checked-out SHA is verified
// against the requested/credential SHA (`workspace_ref_drift` when
// the branch moved), `prepared.push()` publishes only the authorized
// branch of a push-scoped credential, and every failure, cancel, and
// `dispose()` removes the scratch tree. Non-code work (no
// `workspace.repository`) requests no credential and runs no git at
// all. All errors are `WorkspaceError` with a stable `code`; messages
// are token-redacted.

import { execFile } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";

/** Env key carrying the per-run token to git child processes only. */
export const WORKSPACE_TOKEN_ENV = "AGENT_RUNNER_JOB_GIT_TOKEN";

const SHA_RE = /^[0-9a-f]{40}$/i;

export class WorkspaceError extends Error {
  constructor(code, message) {
    super(message);
    this.name = "WorkspaceError";
    this.code = code;
  }
}

const isObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const isNonEmptyString = (v) => typeof v === "string" && v.length > 0;
const isSha = (v) => typeof v === "string" && SHA_RE.test(v);

function redact(text, token) {
  let out = String(text ?? "");
  if (isNonEmptyString(token)) out = out.split(token).join("[REDACTED]");
  return out.slice(0, 500);
}

/**
 * Canonical `owner/repo` for a repository named as `owner/repo`, an
 * `https://github.com/owner/repo[.git]` URL, or a
 * `git@github.com:owner/repo` SSH form. URLs embedding credentials,
 * non-GitHub hosts, and anything else throw
 * `workspace_invalid_request` — the clone URL is rebuilt from the
 * canonical form here, never taken verbatim from caller input.
 */
export function normalizeRepository(input) {
  const invalid = (message) => new WorkspaceError("workspace_invalid_request", message);
  if (!isNonEmptyString(input) || input.trim() !== input) {
    throw invalid("workspace repository must be a non-empty string without surrounding whitespace");
  }
  let value = input.trim();
  if (value.includes("://")) {
    let url;
    try {
      url = new URL(value);
    } catch {
      throw invalid(`workspace repository is not a valid URL: ${value}`);
    }
    if (url.protocol !== "https:") throw invalid("workspace repository URL must use https");
    if (url.username || url.password) {
      throw invalid("workspace repository URL must not embed credentials");
    }
    if (url.hostname !== "github.com") {
      throw invalid(`workspace repository host must be github.com, got ${url.hostname}`);
    }
    value = url.pathname.replace(/^\/+/, "");
  } else if (value.startsWith("git@github.com:")) {
    value = value.slice("git@github.com:".length);
  }
  value = value.replace(/\.git$/, "").replace(/\/+$/, "");
  const match = /^([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)$/.exec(value);
  if (!match || match[1].startsWith(".") || match[2] === "." || match[2] === "..") {
    throw invalid(`workspace repository must be owner/repo, got ${input}`);
  }
  return `${match[1]}/${match[2]}`.toLowerCase();
}

/** The credential-free HTTPS clone URL for a canonical repository. */
export function repositoryUrl(repository) {
  return `https://github.com/${normalizeRepository(repository)}.git`;
}

/**
 * Canonical branch ref: `refs/heads/main` and `main` both become
 * `main`; a full 40-hex SHA stays as-is (detached checkout). Other
 * ref namespaces and unsafe shapes throw `workspace_invalid_request`.
 */
export function normalizeRef(input) {
  const invalid = (message) => new WorkspaceError("workspace_invalid_request", message);
  if (!isNonEmptyString(input)) throw invalid("workspace ref must be a non-empty string");
  let value = input.trim();
  if (value !== input || /[\s\x00-\x1f\x7f]/.test(value)) {
    throw invalid(`workspace ref must not contain whitespace or control characters: ${input}`);
  }
  if (value.startsWith("refs/heads/")) value = value.slice("refs/heads/".length);
  else if (value.startsWith("refs/")) throw invalid(`only branch refs are supported, got ${input}`);
  if (
    !value ||
    value.startsWith("-") ||
    value.startsWith("/") ||
    value.endsWith("/") ||
    value.includes("..") ||
    value.includes("//") ||
    value.includes("~") ||
    value.includes("^") ||
    value.includes(":")
  ) {
    throw invalid(`workspace ref is not a safe branch name: ${input}`);
  }
  return isSha(value) ? value.toLowerCase() : value;
}

/**
 * The exact repository/ref request a job needs, or null for non-code
 * work (no `workspace.repository`): non-code jobs request no Git
 * credential and run no git. Throws `workspace_invalid_request` for a
 * malformed repository, ref, or expected SHA.
 */
export function resolveWorkspaceRequest(job, { grantId = null } = {}) {
  const workspace = job?.workspace;
  if (!isObject(workspace) || workspace.repository === undefined || workspace.repository === null || workspace.repository === "") {
    return null;
  }
  const repository = normalizeRepository(workspace.repository);
  const rawRef = workspace.ref ?? workspace.branch ?? null;
  if (!isNonEmptyString(rawRef)) {
    throw new WorkspaceError("workspace_invalid_request", "a GitHub workspace requires an exact workspace.ref");
  }
  const ref = normalizeRef(rawRef);
  const rawSha = workspace.sha ?? workspace.expectedSha ?? workspace.commitSha ?? null;
  if (rawSha !== null && !isSha(rawSha)) {
    throw new WorkspaceError("workspace_invalid_request", `workspace sha must be a 40-hex commit, got ${rawSha}`);
  }
  return {
    jobId: job?.id ?? null,
    // The grant binding is claim/record metadata passed by the caller,
    // never a field read off the stored job.
    grantId: grantId ?? null,
    mode: job?.mode ?? null,
    repository,
    ref,
    branch: isSha(ref) ? null : ref,
    sha: rawSha ? rawSha.toLowerCase() : null,
  };
}

/** True when the job names GitHub repository work needing a credential. */
export function workspaceNeedsGit(job) {
  return resolveWorkspaceRequest(job) !== null;
}

function credentialCanPush(credential) {
  if (credential.canPush === true || credential.push === true) return true;
  if (isObject(credential.permissions) && credential.permissions.push === true) return true;
  if (credential.access === "write") return true;
  const scopes = credential.scopes ?? credential.permissions?.scopes;
  return Array.isArray(scopes) && scopes.some((s) => s === "push" || s === "repo:push" || s === "workspace.push");
}

/**
 * Validate a provider-returned credential against the exact request:
 * repository and ref must match precisely, the token must be present
 * and unexpired at virtual time `now`, and a credential SHA must not
 * contradict the requested SHA. Returns the normalized credential
 * `{ token, repository, ref, branch, sha, canPush, expiresAt }`.
 * Throws named `WorkspaceError`s; never echoes the token.
 */
export function validateRepositoryCredential(credential, request, { now = Date.now } = {}) {
  const authFailed = (message) => new WorkspaceError("workspace_auth_failed", message);
  if (!isObject(credential)) throw authFailed("repository credential grant returned no credential");
  const token = credential.token ?? credential.accessToken ?? credential.credential;
  if (!isNonEmptyString(token)) throw authFailed("repository credential grant returned no token");
  const rawRepository = credential.repository ?? credential.repo;
  let repository = null;
  try {
    repository = isNonEmptyString(rawRepository) ? normalizeRepository(rawRepository) : null;
  } catch {
    repository = null;
  }
  if (repository !== request.repository) {
    throw new WorkspaceError(
      "workspace_cross_repo_credential",
      `repository credential is scoped to ${repository ?? "no repository"}, not the requested ${request.repository}`,
    );
  }
  const rawRef = credential.ref ?? credential.branch;
  let ref = null;
  try {
    ref = isNonEmptyString(rawRef) ? normalizeRef(rawRef) : null;
  } catch {
    ref = null;
  }
  if (ref !== request.ref) {
    throw new WorkspaceError(
      "workspace_ref_mismatch",
      `repository credential is scoped to ref ${ref ?? "none"}, not the requested ${request.ref}`,
    );
  }
  const rawSha = credential.sha ?? credential.commitSha ?? credential.expectedSha ?? null;
  if (rawSha !== null && !isSha(rawSha)) throw authFailed("repository credential returned a malformed sha");
  const sha = rawSha ? rawSha.toLowerCase() : null;
  if (request.sha && sha && sha !== request.sha) {
    throw new WorkspaceError(
      "workspace_ref_mismatch",
      `repository credential is scoped to sha ${sha}, not the requested ${request.sha}`,
    );
  }
  const expiresAt = credential.expiresAt ?? credential.expiry ?? null;
  if (expiresAt !== null && !(now() < expiresAt)) {
    throw authFailed("repository credential is expired");
  }
  return {
    token,
    repository,
    ref,
    // A SHA ref is a detached checkout, never a branch.
    branch: isSha(ref) ? null : (request.branch ?? ref),
    sha,
    canPush: credentialCanPush(credential),
    expiresAt,
  };
}

/**
 * Production git runner: execFile (never a shell) with the
 * caller-built job-scoped environment. Resolves
 * `{ exitCode, stdout, stderr }` for ordinary nonzero exits and
 * rejects only on abort or a spawn failure with no exit code.
 */
export function createSpawnGitRunner({ binary = "git" } = {}) {
  return (argv, { cwd, env, signal } = {}) =>
    new Promise((resolvePromise, rejectPromise) => {
      execFile(binary, argv, { cwd, env, signal, maxBuffer: 1_048_576 }, (error, stdout, stderr) => {
        if (error && signal?.aborted) {
          rejectPromise(error);
          return;
        }
        if (error && typeof error.code !== "number" && !stdout && !stderr) {
          resolvePromise({ exitCode: 127, stdout: "", stderr: String(error?.message ?? error) });
          return;
        }
        resolvePromise({
          exitCode: error ? (typeof error.code === "number" ? error.code : 1) : 0,
          stdout: stdout ?? "",
          stderr: stderr ?? "",
        });
      });
    });
}

const AUTH_FAILURE_RE = /authentication failed|authorization|401|403|permission denied|invalid username|access denied/i;

function gitFailure(result, { authCode = "workspace_auth_failed", fallbackCode, token, action, repository }) {
  const detail = redact(result?.stderr || result?.stdout, token);
  const code = AUTH_FAILURE_RE.test(detail) ? authCode : fallbackCode;
  const where = isNonEmptyString(repository) ? ` for ${repository}` : "";
  return new WorkspaceError(code, `${action}${where} failed: ${detail || `git exited ${result?.exitCode}`}`);
}

function abortError(signal) {
  if (signal?.aborted) return new WorkspaceError("workspace_aborted", "workspace preparation was canceled");
  return null;
}

/**
 * Prepares disposable per-job GitHub checkouts on this node.
 * `credentialProvider` is a function or an object with
 * `requestCredential` / `requestRepositoryCredential` / `issue` /
 * `getCredential`; it receives only `{ jobId, grantId, mode,
 * repository, ref, branch, sha }` and returns the scoped credential
 * (sync or async). `runGit(argv, { cwd, env, signal })` is injectable
 * (see `createSpawnGitRunner` / `createFakeGit`); `now` is an
 * injectable clock for credential expiry.
 */
export class WorkspacePreparer {
  #provider;
  #runGit;
  #scratchRoot;
  #now;

  constructor({ credentialProvider, credentialRequest, runGit, scratchRoot = tmpdir(), now = Date.now } = {}) {
    const provider = credentialProvider ?? credentialRequest ?? null;
    if (
      provider !== null &&
      typeof provider !== "function" &&
      !(isObject(provider) && ["requestCredential", "requestRepositoryCredential", "issue", "getCredential"].some((m) => typeof provider[m] === "function"))
    ) {
      throw new TypeError("credentialProvider must be a function or provide requestCredential(request)");
    }
    if (runGit !== undefined && typeof runGit !== "function") {
      throw new TypeError("runGit must be a function (argv, { cwd, env, signal })");
    }
    this.#provider = provider;
    this.#runGit = runGit ?? createSpawnGitRunner();
    this.#scratchRoot = scratchRoot;
    this.#now = now;
  }

  async #requestCredential(request, signal) {
    if (!this.#provider) {
      throw new WorkspaceError(
        "workspace_auth_failed",
        "no repository credential provider configured; refusing to fall back to any owner credential",
      );
    }
    const already = abortError(signal);
    if (already) throw already;
    // The provider receives the AbortSignal and the request is raced
    // against it: cancellation settles preparation promptly (with
    // scratch cleanup in the caller) even when the provider stalls
    // and never observes the signal itself.
    let pending;
    try {
      const payload = { ...request, signal };
      pending = Promise.resolve(
        typeof this.#provider === "function"
          ? this.#provider(payload)
          : (this.#provider.requestCredential ?? this.#provider.requestRepositoryCredential ?? this.#provider.issue ?? this.#provider.getCredential).call(this.#provider, payload),
      );
    } catch (error) {
      if (error instanceof WorkspaceError) throw error;
      throw new WorkspaceError(
        "workspace_auth_failed",
        `repository credential request failed: ${redact(error?.message ?? String(error), null)}`,
      );
    }
    try {
      if (!signal) return await pending;
      return await new Promise((resolvePromise, rejectPromise) => {
        const onAbort = () => rejectPromise(abortError(signal));
        signal.addEventListener("abort", onAbort, { once: true });
        pending.then(
          (value) => { signal.removeEventListener("abort", onAbort); resolvePromise(value); },
          (error) => { signal.removeEventListener("abort", onAbort); rejectPromise(error); },
        );
      });
    } catch (error) {
      const aborted = abortError(signal);
      if (aborted) throw aborted;
      if (error instanceof WorkspaceError) throw error;
      throw new WorkspaceError(
        "workspace_auth_failed",
        `repository credential request failed: ${redact(error?.message ?? String(error), null)}`,
      );
    }
  }

  #gitEnv(token, { home, gitconfig, askpass }) {
    // Built from scratch (never spread from the parent env): only PATH
    // is inherited, so no owner token (GH_TOKEN, *_TOKEN, …) can leak
    // into the job-scoped transport or serve as a fallback.
    return {
      PATH: process.env.PATH ?? "/usr/bin:/bin",
      HOME: home,
      XDG_CONFIG_HOME: join(home, ".config"),
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_CONFIG_GLOBAL: gitconfig,
      GIT_TERMINAL_PROMPT: "0",
      GIT_ASKPASS: askpass,
      [WORKSPACE_TOKEN_ENV]: token,
    };
  }

  async #run(argv, { cwd, env, signal, token, fallbackCode = "workspace_clone_failed" }) {
    try {
      return await this.#runGit(argv, { cwd, env, signal });
    } catch (error) {
      const aborted = abortError(signal);
      if (aborted) throw aborted;
      throw new WorkspaceError(fallbackCode, `git invocation failed: ${redact(error?.message ?? String(error), token)}`);
    }
  }

  /**
   * Prepare the disposable checkout for `job`. Non-code jobs resolve
   * a `{ kind: "local", path: null }` handle without touching the
   * credential provider or git. Code jobs resolve a prepared handle
   * a `{ kind: "github", path, repository, ref, branch, sha, canPush,
   * currentHead(), isAncestor(), push(), dispose() }` (the token stays in the closure — never a
   * property). Any failure cleans the scratch tree and throws a
   * named `WorkspaceError`; there is no fallback retry.
   */
  async prepare(job, { signal, onEvent, grantId, claim } = {}) {
    const request = resolveWorkspaceRequest(job, { grantId });
    if (request === null) {
      let disposed = false;
      return {
        kind: "local",
        path: null,
        workspaceRoot: null,
        scratchDir: null,
        repository: null,
        ref: null,
        branch: null,
        sha: null,
        checkoutSha: null,
        canPush: false,
        get disposed() { return disposed; },
        async currentHead() {
          throw new WorkspaceError("workspace_push_denied", "a non-code workspace has no repository HEAD to read");
        },
        async isAncestor() {
          throw new WorkspaceError("workspace_push_denied", "a non-code workspace has no repository history to inspect");
        },
        async push() {
          throw new WorkspaceError("workspace_push_denied", "a non-code workspace has no repository to push to");
        },
        async dispose() { disposed = true; },
      };
    }

    const emit = (event) => { try { onEvent?.(event); } catch { /* observer errors never fail preparation */ } };
    let runDir = null;
    let liveToken = null;
    try {
      const aborted = abortError(signal);
      if (aborted) throw aborted;
      const credential = validateRepositoryCredential(
        // The claim rides the provider request (node-local, trusted
        // in-process code only) so a claim-carried credential — the
        // dispatcher's matched repository credential — can be used
        // for this run's clone/push. It is never part of the stored
        // job or the validated credential scope below.
        await this.#requestCredential({ ...request, claim: claim ?? null }, signal),
        request,
        { now: this.#now },
      );
      liveToken = credential.token;
      // A SHA ref names the exact commit to check out; a branch ref
      // checks out its tip and is verified against any pinned SHA.
      const expectedSha = request.sha ?? credential.sha ?? (isSha(request.ref) ? request.ref : null);

      mkdirSync(this.#scratchRoot, { recursive: true });
      runDir = mkdtempSync(join(this.#scratchRoot, "agent-runner-ws-"));
      const checkoutDir = join(runDir, "checkout");
      const home = join(runDir, "home");
      const gitconfig = join(runDir, "gitconfig");
      const askpass = join(runDir, "git-askpass.sh");
      mkdirSync(home, { recursive: true });
      writeFileSync(gitconfig, "");
      // The helper names the env var only; the token value itself is
      // never written to any file.
      writeFileSync(
        askpass,
        '#!/bin/sh\ncase "$1" in\n*Username*) printf %s "x-access-token" ;;\n*) printf %s "$' + WORKSPACE_TOKEN_ENV + '" ;;\nesac\n',
      );
      chmodSync(askpass, 0o700);
      const paths = { home, gitconfig, askpass };

      const cloneArgv = ["-c", "credential.helper=", "clone", "--no-tags"];
      if (credential.branch && !isSha(request.ref)) cloneArgv.push("--single-branch", "--branch", credential.branch);
      cloneArgv.push(repositoryUrl(request.repository), checkoutDir);
      const env = this.#gitEnv(liveToken, paths);
      const clone = await this.#run(cloneArgv, { cwd: runDir, env, signal, token: liveToken });
      const abortedAfterClone = abortError(signal);
      if (abortedAfterClone) throw abortedAfterClone;
      if (clone.exitCode !== 0) {
        throw gitFailure(clone, { fallbackCode: "workspace_clone_failed", token: liveToken, action: "repository clone", repository: request.repository });
      }

      // A SHA ref has no branch to clone: detach HEAD at exactly that
      // commit, then let the verification below compare it against
      // the expected SHA (drift when a separately pinned SHA differs).
      if (isSha(request.ref)) {
        const checkout = await this.#run(["checkout", "--detach", request.ref], { cwd: checkoutDir, env, signal, token: liveToken });
        const abortedAfterCheckout = abortError(signal);
        if (abortedAfterCheckout) throw abortedAfterCheckout;
        if (checkout.exitCode !== 0) {
          throw gitFailure(checkout, { fallbackCode: "workspace_clone_failed", token: liveToken, action: "ref checkout", repository: request.repository });
        }
      }

      const head = await this.#run(["rev-parse", "HEAD"], { cwd: checkoutDir, env, signal, token: liveToken });
      if (head.exitCode !== 0) {
        throw gitFailure(head, { fallbackCode: "workspace_clone_failed", token: liveToken, action: "checkout verification" });
      }
      const actualSha = String(head.stdout ?? "").trim().toLowerCase();
      if (!isSha(actualSha)) {
        throw new WorkspaceError("workspace_clone_failed", `checkout verification returned no commit sha: ${redact(head.stdout, liveToken)}`);
      }
      if (expectedSha && actualSha !== expectedSha) {
        throw new WorkspaceError(
          "workspace_ref_drift",
          `repository ${request.repository} ref ${request.ref} moved: expected ${expectedSha}, checked out ${actualSha}`,
        );
      }

      let disposed = false;
      const tokenRef = { value: liveToken };
      // Only non-secret scope fields are captured by the handle's
      // closures — never the credential object, whose token must be
      // droppable by dispose(). The token lives solely in tokenRef.
      const scope = {
        repository: credential.repository,
        ref: credential.ref,
        branch: credential.branch,
        canPush: credential.canPush,
      };
      const prepared = {
        kind: "github",
        path: checkoutDir,
        workspaceRoot: checkoutDir,
        scratchDir: runDir,
        repository: scope.repository,
        ref: scope.ref,
        branch: scope.branch,
        sha: actualSha,
        checkoutSha: actualSha,
        canPush: scope.canPush,
        get disposed() { return disposed; },
        currentHead: async ({ signal: headSignal } = {}) => {
          if (disposed || !tokenRef.value) {
            throw new WorkspaceError("workspace_disposed", "workspace was already disposed; its checkout is gone");
          }
          const headEnv = this.#gitEnv(tokenRef.value, paths);
          const current = await this.#run(["rev-parse", "HEAD"], { cwd: checkoutDir, env: headEnv, signal: headSignal, token: tokenRef.value, fallbackCode: "workspace_push_failed" });
          if (current.exitCode !== 0) {
            throw gitFailure(current, { fallbackCode: "workspace_push_failed", token: tokenRef.value, action: "HEAD verification" });
          }
          const sha = String(current.stdout ?? "").trim().toLowerCase();
          if (!isSha(sha)) {
            throw new WorkspaceError("workspace_push_failed", `HEAD verification returned no commit sha: ${redact(current.stdout, tokenRef.value)}`);
          }
          return sha;
        },
        isAncestor: async (ancestorSha, descendantSha, { signal: ancestorSignal } = {}) => {
          if (disposed || !tokenRef.value) {
            throw new WorkspaceError("workspace_disposed", "workspace was already disposed; its checkout is gone");
          }
          const ancestor = String(ancestorSha ?? "").trim().toLowerCase();
          const descendant = String(descendantSha ?? "").trim().toLowerCase();
          if (!isSha(ancestor) || !isSha(descendant)) {
            throw new WorkspaceError("workspace_push_failed", "ancestor verification requires two commit shas");
          }
          const ancestorEnv = this.#gitEnv(tokenRef.value, paths);
          // git merge-base --is-ancestor exits 0 when the ancestor is
          // reachable from the descendant, 1 when it is not, and
          // anything else (e.g. an unknown object) is a failure the
          // caller must fail closed on — never read as "not ahead".
          const result = await this.#run(
            ["merge-base", "--is-ancestor", ancestor, descendant],
            { cwd: checkoutDir, env: ancestorEnv, signal: ancestorSignal, token: tokenRef.value, fallbackCode: "workspace_push_failed" },
          );
          if (result.exitCode === 0) return true;
          if (result.exitCode === 1) return false;
          throw gitFailure(result, { fallbackCode: "workspace_push_failed", token: tokenRef.value, action: "ancestor verification" });
        },
        push: async ({ branch, signal: pushSignal, acceptPublished = false } = {}) => {
          if (disposed || !tokenRef.value) {
            throw new WorkspaceError("workspace_push_denied", "workspace was already disposed; its per-run credential is gone");
          }
          if (!scope.canPush) {
            throw new WorkspaceError("workspace_push_denied", `credential for ${request.repository} does not permit pushing`);
          }
          const target = branch === undefined ? scope.branch : normalizeRef(branch);
          if (!target || target !== scope.branch) {
            throw new WorkspaceError(
              "workspace_push_denied",
              `credential for ${request.repository} authorizes pushes to ${scope.branch}, not ${target ?? "none"}`,
            );
          }
          const pushEnv = this.#gitEnv(tokenRef.value, paths);
          const sha = await prepared.currentHead({ signal: pushSignal });
          const ref = `refs/heads/${target}`;
          // Use the original URL and never expose the token to checkout hooks.
          const url = repositoryUrl(request.repository);
          const git = (...args) => this.#run(
            ["-c", "credential.helper=", "-c", "core.hooksPath=/dev/null", ...args],
            { cwd: checkoutDir, env: pushEnv, signal: pushSignal, token: tokenRef.value, fallbackCode: "workspace_push_failed" },
          );
          const result = await git("push", "--no-tags", url, `HEAD:${ref}`);
          const publication = { repository: request.repository, branch: target, sha };
          if (result.exitCode === 0) return publication;

          // A worker may have pushed a rewritten HEAD to its PR while
          // leaving the per-run branch on the pre-rebase history. GitHub
          // keeps the PR head ref even after deleting the source branch.
          if (acceptPublished && target.startsWith("runner/") && /\[rejected\].*\((non-fast-forward|fetch first)\)/.test(result.stderr)) {
            const refs = await git("ls-remote", "--refs", url, "refs/heads/*", "refs/pull/*/head");
            if (refs.exitCode === 0) {
              const tips = refs.stdout.split("\n").map(line => line.split("\t"));
              if (tips.some(([tip]) => tip === sha)) return { ...publication, alreadyPublished: true };

              // The run branch itself may have advanced beyond HEAD.
              const tip = tips.find(([, name]) => name === ref)?.[0];
              if (isSha(tip)) {
                const fetched = await git("fetch", "--no-tags", "--no-recurse-submodules", "--no-write-fetch-head", url, ref);
                if (fetched.exitCode === 0 && await prepared.isAncestor(sha, tip, { signal: pushSignal })) {
                  return { ...publication, alreadyPublished: true };
                }
              }
            }
          }
          // An authentication/authorization refusal by git at push is
          // a refused credential (NOT-1936): workspace_auth_failed
          // naming the repository (hence its owner), never
          // workspace_push_denied — that code is reserved for the
          // local scope checks above (disposed, read-only, wrong
          // branch) that never reach git.
          throw gitFailure(result, { fallbackCode: "workspace_push_failed", authCode: "workspace_auth_failed", token: tokenRef.value, action: "branch push", repository: request.repository });
        },
        dispose: async () => {
          if (disposed) return;
          disposed = true;
          tokenRef.value = null;
          rmSync(runDir, { recursive: true, force: true });
        },
      };
      emit({ kind: "workspace", status: "prepared", repository: request.repository, ref: credential.ref, sha: actualSha });
      return prepared;
    } catch (error) {
      const wrapped = error instanceof WorkspaceError
        ? error
        : new WorkspaceError("workspace_clone_failed", `workspace preparation failed: ${redact(error?.message ?? String(error), liveToken)}`);
      emit({ kind: "workspace", status: "failed", code: wrapped.code, repository: request.repository, ref: request.ref });
      liveToken = null;
      if (runDir) {
        try { rmSync(runDir, { recursive: true, force: true }); } catch { /* best-effort cleanup; the named error still surfaces */ }
      }
      throw wrapped;
    }
  }
}

export function createWorkspacePreparer(options) {
  return new WorkspacePreparer(options);
}

/** One-shot convenience: prepare with a throwaway preparer. */
export async function prepareWorkspace(job, options = {}) {
  return createWorkspacePreparer(options).prepare(job, options);
}

// ---------------------------------------------------------------------------
// Fake git double for deterministic tests (no live service calls).
//
// `createFakeGit({ refs, credentials })` simulates a GitHub remote:
// `refs` maps canonical repository -> { branch: sha }; `credentials`
// maps token -> { repository, branch?, branches?, canPush? }. Its
// `runGit(argv, { cwd, env, signal })` enforces the same transport
// contract the preparer relies on — the token arrives only via
// `WORKSPACE_TOKEN_ENV` in env, a clone/push whose credential is not
// scoped to that repository (or, for push, that branch) fails with an
// authentication error — and records every call in `calls` for argv /
// env assertions. Clones materialize a real directory (clean remote
// config, HEAD, one tracked file) so retained-config scans are real.
// ---------------------------------------------------------------------------

export function createFakeGit({ refs = {}, credentials = {} } = {}) {
  const remote = new Map();
  for (const [repository, branches] of Object.entries(refs)) {
    remote.set(normalizeRepository(repository), new Map(Object.entries(branches)));
  }
  const knownShas = new Map();
  for (const [repository, branches] of remote) {
    knownShas.set(repository, new Set(branches.values()));
  }
  // Commit graph per repository: sha -> parent shas. Remote branch
  // tips start as roots; advanceHead()/replaceHead() record the
  // parentage of commits an agent makes in a clone so
  // `merge-base --is-ancestor` can answer ancestry questions.
  const parentsByRepository = new Map();
  for (const [repository, branches] of remote) {
    const graph = new Map();
    for (const sha of branches.values()) graph.set(sha.toLowerCase(), new Set());
    parentsByRepository.set(repository, graph);
  }
  const recordCommit = (repository, sha, parents = []) => {
    const normalized = sha.toLowerCase();
    if (!knownShas.has(repository)) knownShas.set(repository, new Set());
    knownShas.get(repository).add(normalized);
    if (!parentsByRepository.has(repository)) parentsByRepository.set(repository, new Map());
    const graph = parentsByRepository.get(repository);
    graph.set(normalized, new Set([...parents].map((p) => String(p).toLowerCase())));
    for (const parent of parents) knownShas.get(repository).add(String(parent).toLowerCase());
    return normalized;
  };
  const clones = new Map();
  const calls = [];

  const credentialFor = (env) => {
    const token = env?.[WORKSPACE_TOKEN_ENV];
    return isNonEmptyString(token) ? credentials[token] ?? null : null;
  };
  const findClone = (cwd) => {
    let current = resolve(cwd ?? ".");
    for (;;) {
      const clone = clones.get(current);
      if (clone) return clone;
      const parent = dirname(current);
      if (parent === current) return null;
      current = parent;
    }
  };
  const authFailure = (url) => ({
    exitCode: 128,
    stdout: "",
    stderr: `fatal: Authentication failed for '${url}'`,
  });

  async function runGit(argv, { cwd, env, signal } = {}) {
    const args = [...(argv ?? [])];
    calls.push({ argv: [...args], cwd: cwd ?? null, env: { ...(env ?? {}) } });
    if (signal?.aborted) {
      const error = new Error("git operation aborted");
      error.name = "AbortError";
      throw error;
    }
    // Strip leading `-c key=value` git options.
    let index = 0;
    while (args[index] === "-c") index += 2;
    const command = args[index];
    const rest = args.slice(index + 1);

    if (command === "clone") {
      const branchAt = rest.indexOf("--branch");
      const branch = branchAt >= 0 ? rest[branchAt + 1] : "main";
      const positional = rest.filter((a, i) => !a.startsWith("-") && rest[i - 1] !== "--branch");
      const [url, dir] = positional;
      let repository;
      try {
        repository = normalizeRepository(url);
      } catch {
        return { exitCode: 128, stdout: "", stderr: `fatal: repository '${url}' does not exist` };
      }
      const credential = credentialFor(env);
      if (!credential || normalizeRepository(credential.repository) !== repository) return authFailure(url);
      const sha = remote.get(repository)?.get(branch);
      if (!sha) return { exitCode: 128, stdout: "", stderr: `fatal: Remote branch ${branch} not found in upstream origin` };
      const checkoutDir = resolve(dir);
      mkdirSync(join(checkoutDir, ".git"), { recursive: true });
      writeFileSync(join(checkoutDir, ".git", "config"), `[remote "origin"]\n\turl = ${url}\n`);
      writeFileSync(join(checkoutDir, ".git", "HEAD"), `${sha}\n`);
      writeFileSync(join(checkoutDir, "README.md"), `checked out ${sha}\n`);
      clones.set(checkoutDir, { repository, branch, sha });
      return { exitCode: 0, stdout: "", stderr: "" };
    }

    if (command === "rev-parse") {
      const clone = findClone(cwd);
      if (!clone) return { exitCode: 128, stdout: "", stderr: "fatal: not a git repository" };
      return { exitCode: 0, stdout: `${clone.sha}\n`, stderr: "" };
    }

    if (command === "checkout") {
      const clone = findClone(cwd);
      if (!clone) return { exitCode: 128, stdout: "", stderr: "fatal: not a git repository" };
      const target = rest.filter((a) => a !== "--detach").at(-1);
      if (!knownShas.get(clone.repository)?.has(target)) {
        return { exitCode: 128, stdout: "", stderr: `error: pathspec '${target}' did not match any file(s) known to git` };
      }
      clone.sha = target;
      writeFileSync(join(cloneDirOf(clone), ".git", "HEAD"), `${target}\n`);
      writeFileSync(join(cloneDirOf(clone), "README.md"), `checked out ${target}\n`);
      return { exitCode: 0, stdout: "", stderr: "" };
    }

    if (command === "merge-base") {
      const clone = findClone(cwd);
      if (!clone) return { exitCode: 128, stdout: "", stderr: "fatal: not a git repository" };
      if (!rest.includes("--is-ancestor")) {
        return { exitCode: 128, stdout: "", stderr: `fatal: fake git: unsupported merge-base form ${rest.join(" ")}` };
      }
      const [ancestorRaw, descendantRaw] = rest.filter((a) => a !== "--is-ancestor");
      const ancestor = String(ancestorRaw ?? "").toLowerCase();
      const descendant = String(descendantRaw ?? "").toLowerCase();
      const known = knownShas.get(clone.repository) ?? new Set();
      if (!known.has(ancestor) || !known.has(descendant)) {
        return { exitCode: 128, stdout: "", stderr: `fatal: Not a valid object name ${!known.has(ancestor) ? ancestorRaw : descendantRaw}` };
      }
      // Breadth-first walk from the descendant through recorded
      // parents (including the descendant itself, matching git's
      // `--is-ancestor` equality semantics).
      const graph = parentsByRepository.get(clone.repository) ?? new Map();
      const seen = new Set([descendant]);
      const queue = [descendant];
      let found = ancestor === descendant;
      while (!found && queue.length > 0) {
        const current = queue.shift();
        for (const parent of graph.get(current) ?? []) {
          if (parent === ancestor) { found = true; break; }
          if (!seen.has(parent)) { seen.add(parent); queue.push(parent); }
        }
      }
      return found
        ? { exitCode: 0, stdout: "", stderr: "" }
        : { exitCode: 1, stdout: "", stderr: "" };
    }

    if (command === "push") {
      const clone = findClone(cwd);
      if (!clone) return { exitCode: 128, stdout: "", stderr: "fatal: not a git repository" };
      const refspec = rest.at(-1) ?? "";
      const branch = refspec.replace(/^HEAD:refs\/heads\//, "");
      const credential = credentialFor(env);
      const branchAllowed = credential &&
        (credential.branches
          ? credential.branches.includes(branch)
          : !credential.branch || credential.branch === branch);
      if (!credential || normalizeRepository(credential.repository) !== clone.repository || credential.canPush !== true || !branchAllowed) {
        return {
          exitCode: 128,
          stdout: "",
          stderr: `fatal: push to ${clone.repository} branch ${branch} denied: permission denied`,
        };
      }
      if (!remote.has(clone.repository)) remote.set(clone.repository, new Map());
      remote.get(clone.repository).set(branch, clone.sha);
      if (!knownShas.has(clone.repository)) knownShas.set(clone.repository, new Set());
      knownShas.get(clone.repository).add(clone.sha);
      return { exitCode: 0, stdout: `pushed ${branch} at ${clone.sha}\n`, stderr: "" };
    }

    return { exitCode: 128, stdout: "", stderr: `fake git: unsupported command ${command ?? "none"}` };
  }

  function cloneDirOf(clone) {
    for (const [dir, value] of clones) if (value === clone) return dir;
    return "";
  }

  return {
    runGit,
    calls,
    /**
     * Simulate the agent committing in a clone: advance that clone's
     * HEAD to `sha` (a known remote commit, e.g. the next fixture SHA)
     * without pushing. A later push publishes exactly this HEAD;
     * writing files without advancing HEAD stays uncommitted-only.
     */
    advanceHead(dir, sha, { parents } = {}) {
      const clone = findClone(dir);
      if (!clone) throw new Error(`advanceHead: no fake clone for ${dir}`);
      if (!isSha(sha)) throw new Error(`advanceHead: sha must be 40-hex, got ${sha}`);
      // Default parentage: the new commit builds on the clone's
      // previous HEAD, so the previous HEAD is its ancestor.
      const normalized = recordCommit(clone.repository, sha, parents ?? [clone.sha]);
      clone.sha = normalized;
      const cloneDir = cloneDirOf(clone);
      writeFileSync(join(cloneDir, ".git", "HEAD"), `${normalized}\n`);
      writeFileSync(join(cloneDir, "README.md"), `checked out ${normalized}\n`);
      return normalized;
    },
    /**
     * Simulate the agent replacing HEAD with an unrelated or
     * behind-the-pin commit (reset/rebase onto a foreign history):
     * HEAD becomes `sha` with exactly `parents` (default: an
     * unrelated root, so no checkout pin is its ancestor).
     */
    replaceHead(dir, sha, parents = []) {
      return this.advanceHead(dir, sha, { parents });
    },
    /** Current remote branch SHAs as a plain nested object (a copy). */
    remoteRefs() {
      const out = {};
      for (const [repository, branches] of remote) out[repository] = Object.fromEntries(branches);
      return out;
    },
  };
}




