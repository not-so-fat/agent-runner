#!/usr/bin/env bash
# Tack clean-install smoke for the public @not-so-fat/agent-runner artifact.
#
# Proves, from the packed tarball only (never the repo src/ tree):
#   1. the manifest is publicly publishable (MIT, public access, no install
#      hooks, no dependencies -- so an offline install fetches nothing private);
#   2. the packed files carry no owner data (no former fixture deck UUID, no
#      device-name example, no home paths, no chat-room/vault markers, no
#      non-example ts.net hosts);
#   3. a stranger installs anonymously with an empty cache/HOME and no
#      credentials (`npm install --offline --ignore-scripts`), and
#      `agent-runner --version` / `protocol` exit 0 with the reviewed version;
#   4. the preserved local functionality works with every AGENT_RUNNER_*/
#      RUNNER_* owner setting absent (fixture submit + local worker run-one);
#   5. the dispatcher opens no exposed default listener: no bind means no
#      daemon, a wildcard/non-loopback bind is refused, and a loopback bind
#      serves /healthz on 127.0.0.1 only.
#
# Runs on Ubuntu 24.04 and macOS (see the tack-install CI job). POSIX-ish
# bash: no bash-4-only constructs, no jq (node parses JSON), no network.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/agent-runner-tack.XXXXXX")
trap '[ -n "${DISPATCHER_PID:-}" ] && kill -9 "$DISPATCHER_PID" 2>/dev/null; rm -rf "$SCRATCH"' EXIT
mkdir -p "$SCRATCH/home" "$SCRATCH/tmp" "$SCRATCH/cache" "$SCRATCH/consumer" "$SCRATCH/ws"
: > "$SCRATCH/empty.npmrc"

# A stranger's environment: no owner configuration, no credentials, empty
# npm cache and user config. PATH is kept so node/npm resolve.
clean_env() {
  env -i \
    PATH="$PATH" \
    HOME="$SCRATCH/home" \
    TMPDIR="$SCRATCH/tmp" \
    npm_config_cache="$SCRATCH/cache" \
    npm_config_userconfig="$SCRATCH/empty.npmrc" \
    npm_config_update_notifier=false \
    "$@"
}

fail() { echo "FAIL: $*" >&2; exit 1; }
pass() { echo "ok: $*"; }

# True while $1 is a live (non-zombie) process. `kill -0` alone reports a
# zombie child as alive until bash reaps it, which would spin the bounded
# polls below for their full grace on some shells/runners.
pid_running() {
  local st
  st=$(ps -o stat= -p "$1" 2>/dev/null) || return 1
  [ -n "$st" ] || return 1
  case "$st" in *Z*) return 1 ;; *) return 0 ;; esac
}

# Stop a background pid with a bounded grace: SIGTERM, poll, then SIGKILL.
# A bare unbounded `wait` on a daemon can hang the whole CI job until the
# runner timeout cancels it (surfaced as a cancelled check with no failure
# log), so every wait on a background process in this script is bounded.
stop_bounded() {
  local pid=$1 n=0
  kill "$pid" 2>/dev/null || true
  while [ "$n" -lt 20 ]; do
    pid_running "$pid" || break
    sleep 0.5
    n=$((n + 1))
  done
  if pid_running "$pid"; then
    kill -9 "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
}

command -v node >/dev/null 2>&1 || fail "node is required"
command -v npm >/dev/null 2>&1 || fail "npm is required"
command -v tar >/dev/null 2>&1 || fail "tar is required"

VERSION=$(node -p 'require("./package.json").version')
[ -n "$VERSION" ] || fail "could not read package version"

# --- 1. Public manifest + packed-file inventory -------------------------------
clean_env npm pack --dry-run --json > "$SCRATCH/pack.json" 2>/dev/null \
  || fail "npm pack --dry-run --json failed"
clean_env node - "$SCRATCH/pack.json" "$VERSION" <<'NODE' || fail "pack inventory assertions failed"
import { readFileSync } from "node:fs";
const [packFile, version] = process.argv.slice(2);
const [pack] = JSON.parse(readFileSync(packFile, "utf8"));
if (pack.name !== "@not-so-fat/agent-runner") throw new Error(`unexpected package name ${pack.name}`);
if (pack.version !== version) throw new Error(`pack version ${pack.version} != manifest ${version}`);
const files = new Set(pack.files.map((f) => f.path.replace(/^package\//, "")));
for (const required of ["package.json", "LICENSE", "README.md", "bin/agent-runner.js", "src/index.js", "contract/job.schema.json"]) {
  if (!files.has(required)) throw new Error(`pack is missing ${required}`);
}
for (const path of files) {
  if (path.startsWith(".git/") || path.startsWith("test") || path.startsWith("tests/") || path.startsWith("docs/") || path.startsWith("scripts/") || path.endsWith(".tgz")) {
    throw new Error(`pack ships a non-release path: ${path}`);
  }
  // Concerning owner features are private modules, not shipped code:
  // configuration gating inside a packed module does not count.
  const base = path.split("/").at(-1);
  if (path.startsWith("private/") || ["outbox.js", "tailnet.js", "mcp-endpoint.js", "standing-keys.js"].includes(base)) {
    throw new Error(`pack ships a private owner module: ${path}`);
  }
}
NODE
pass "npm pack --dry-run lists the reviewed public files only"

# --- 2. Pack for real; inspect the packed manifest and payload ----------------
clean_env npm pack --json --pack-destination "$SCRATCH" > "$SCRATCH/pack-real.json" 2>/dev/null \
  || fail "npm pack failed"
TARBALL="$SCRATCH/not-so-fat-agent-runner-$VERSION.tgz"
[ -f "$TARBALL" ] || fail "packed tarball $TARBALL not found"
mkdir -p "$SCRATCH/packed"
tar -xzf "$TARBALL" -C "$SCRATCH/packed"
clean_env node - "$SCRATCH/packed/package/package.json" "$SCRATCH/packed/package" "$VERSION" <<'NODE' || fail "packed manifest/payload assertions failed"
import { readFileSync, readdirSync, statSync } from "node:fs";
import { join } from "node:path";
const [manifestFile, pkgDir, version] = process.argv.slice(2);
const manifest = JSON.parse(readFileSync(manifestFile, "utf8"));
if (manifest.private === true) throw new Error("packed manifest is private:true (not publishable)");
if (manifest.license !== "MIT") throw new Error(`packed manifest license is ${manifest.license}, expected MIT`);
if (manifest.publishConfig?.access !== "public") throw new Error("packed manifest publishConfig.access is not public");
for (const field of ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies"]) {
  const deps = manifest[field];
  if (deps && Object.keys(deps).length > 0) throw new Error(`packed manifest carries ${field}: ${Object.keys(deps).join(", ")}`);
}
for (const hook of ["preinstall", "install", "postinstall", "prepublish", "preprepare", "prepare", "prepack", "postpack"]) {
  if (manifest.scripts?.[hook]) throw new Error(`packed manifest has an install-time script: ${hook}`);
}
if (manifest.bin?.["agent-runner"] !== "./bin/agent-runner.js") throw new Error("packed manifest lost the agent-runner bin");
for (const subpath of ["./outbox", "./tailnet", "./mcp-endpoint"]) {
  if (manifest.exports?.[subpath] !== undefined) throw new Error(`packed manifest still exports private module ${subpath}`);
}
for (const target of Object.values(manifest.exports ?? {})) {
  const base = String(target).split("/").at(-1);
  if (["outbox.js", "tailnet.js", "mcp-endpoint.js", "standing-keys.js"].includes(base)) {
    throw new Error(`packed manifest export targets a private module: ${target}`);
  }
}
// No owner data in the payload: the golden deck id is the synthetic fixture
// UUID, and no packed file names a device, a home directory, a chat room, a
// vault path, or a non-example ts.net host.
const leaderEdit = JSON.parse(readFileSync(join(pkgDir, "contract/vectors/leader-edit.json"), "utf8"));
if (leaderEdit.job.deckId !== "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa") {
  throw new Error("golden vector deckId is not the synthetic fixture UUID");
}
const files = [];
(function walk(dir, rel) {
  for (const name of readdirSync(dir)) {
    const full = join(dir, name);
    const r = rel ? `${rel}/${name}` : name;
    if (statSync(full).isDirectory()) walk(full, r); else files.push(r);
  }
})(pkgDir, "");
const forbidden = [
  [/macbook-pro/i, "device-name example"],
  [/huddo/i, "chat-room marker"],
  [/vault/i, "vault marker"],
  [/\/Users\/[A-Za-z]/, "home-directory path"],
  [/\/home\/[A-Za-z]/, "home-directory path"],
  [/[A-Za-z0-9-]+\.ts\.net/, "ts.net host (only the generic range rule may ship)"],
];
for (const file of files) {
  if (file === "package.json") continue;
  const text = readFileSync(join(pkgDir, file), "utf8");
  for (const [pattern, label] of forbidden) {
    // The documented rule names the *.ts.net suffix class generically; a
    // concrete host is a label immediately before .ts.net that is not the
    // wildcard/example forms in comments. Reject only concrete hosts.
    if (label.includes("ts.net")) {
      const concrete = text.match(/[A-Za-z0-9-]+\.ts\.net/g)?.filter((h) => h !== "example.ts.net") ?? [];
      if (concrete.length > 0) throw new Error(`${file} ships ${label}: ${concrete[0]}`);
      continue;
    }
    if (pattern.test(text)) throw new Error(`${file} ships ${label}`);
  }
}
if (version !== manifest.version) throw new Error("packed version mismatch");
NODE
pass "packed manifest is MIT/public with no dependencies, no install hooks, no owner data"

# --- 3. Anonymous offline install into a clean consumer -----------------------
printf '{"name":"tack-smoke","version":"0.0.0","private":true,"type":"module"}\n' > "$SCRATCH/consumer/package.json"
(cd "$SCRATCH/consumer" && clean_env npm install --offline --ignore-scripts --no-audit --no-fund "$TARBALL" >/dev/null 2>&1) \
  || fail "offline --ignore-scripts install of the packed tarball failed"
BIN="$SCRATCH/consumer/node_modules/.bin/agent-runner"
[ -x "$BIN" ] || fail "installed agent-runner bin is not executable"
INSTALLED_TOP=$(ls "$SCRATCH/consumer/node_modules")
[ "$INSTALLED_TOP" = "@not-so-fat" ] || fail "install fetched unexpected top-level packages: $INSTALLED_TOP"
INSTALLED_PKGS=$(ls "$SCRATCH/consumer/node_modules/@not-so-fat")
[ "$INSTALLED_PKGS" = "agent-runner" ] || fail "install fetched unexpected scoped packages: $INSTALLED_PKGS"
pass "offline install fetched nothing private (single package, empty cache)"

GOT_VERSION=$(clean_env "$BIN" --version) || fail "agent-runner --version exited nonzero"
[ "$GOT_VERSION" = "$VERSION" ] || fail "agent-runner --version printed '$GOT_VERSION', expected '$VERSION'"
GOT_PROTOCOL=$(clean_env "$BIN" protocol) || fail "agent-runner protocol exited nonzero"
[ "$GOT_PROTOCOL" = "agent-runner/$VERSION" ] || fail "agent-runner protocol printed '$GOT_PROTOCOL'"
pass "agent-runner --version and protocol work from node_modules/.bin with no credentials"

# The private owner modules must be unreachable from the installed public
# package: no subpath export resolves, while the public core loads. (The
# Deck binding modules are public core since NOT-1671 — ./deck-mcp and
# ./deck-keys resolve — but their old private names do not.)
for PRIV_SUB in outbox tailnet mcp-endpoint; do
  if (cd "$SCRATCH/consumer" && clean_env node --input-type=module -e "import('@not-so-fat/agent-runner/$PRIV_SUB')" >/dev/null 2>&1); then
    fail "installed public package still resolves private subpath @$PRIV_SUB"
  fi
done
(cd "$SCRATCH/consumer" && clean_env node --input-type=module -e 'import("@not-so-fat/agent-runner")' >/dev/null 2>&1) \
  || fail "installed public package core (index) failed to load without private modules"
pass "private owner modules are absent and unexported in the installed public package"

# --- 4. Preserved local functionality with no owner configuration -------------
DRY_RUN=$(clean_env "$BIN" submit --fixture --dry-run 2>/dev/null) || fail "fixture submit --dry-run failed"
case "$DRY_RUN" in *'"accept":true'*) ;; *) fail "fixture submit --dry-run did not accept: $DRY_RUN" ;; esac

RUN_ONE=$(cd "$SCRATCH/ws" && clean_env "$BIN" node run-one --fixture --workspace "$SCRATCH/ws" 2>/dev/null) \
  || fail "fixture node run-one failed"
case "$RUN_ONE" in *'"status":"completed"'*) ;; *) fail "fixture node run-one did not complete: $RUN_ONE" ;; esac
[ -f "$SCRATCH/ws/result.json" ] || fail "fixture run-one wrote no result.json"
pass "local dispatch preserved without private modules (fixture submit + worker run-one)"

# --- 5. No exposed default listener -------------------------------------------
# Bounded like every other background probe below: a bare dispatcher that
# started serving would otherwise hang this foreground call until the job
# timeout cancels the run with no failure log to diagnose.
clean_env "$BIN" dispatcher >"$SCRATCH/no-bind.log" 2>&1 &
NO_BIND_PID=$!
_n=0
while pid_running "$NO_BIND_PID"; do
  if [ "$_n" -ge 20 ]; then
    echo "--- no-bind dispatcher log ---" >&2
    cat "$SCRATCH/no-bind.log" >&2 2>/dev/null || true
    stop_bounded "$NO_BIND_PID"
    fail "bare 'agent-runner dispatcher' (no --bind) started a listener (still running after 10s grace)"
  fi
  sleep 0.5
  _n=$((_n + 1))
done
wait "$NO_BIND_PID" 2>/dev/null && fail "bare 'agent-runner dispatcher' (no --bind) exited 0" \
  || pass "no default listener: dispatcher without --bind refuses to serve"

# A wildcard bind must be refused promptly, never serve. Poll (bounded)
# rather than checking once after a fixed sleep: on a cold/slow runner the
# process may still be starting at 3s and would be misjudged as serving,
# while a truly serving process is still running after the full grace.
PORT=$(node -e 'const net=require("net");const s=net.createServer();s.listen(0,"127.0.0.1",()=>{console.log(s.address().port);s.close();});')
[ -n "$PORT" ] || fail "could not allocate a probe port"
clean_env "$BIN" dispatcher --bind "0.0.0.0:$PORT" >"$SCRATCH/wildcard.log" 2>&1 &
WILD_PID=$!
_n=0
while pid_running "$WILD_PID"; do
  if [ "$_n" -ge 20 ]; then
    echo "--- wildcard dispatcher log ---" >&2
    cat "$SCRATCH/wildcard.log" >&2 2>/dev/null || true
    kill -9 "$WILD_PID" 2>/dev/null || true
    wait "$WILD_PID" 2>/dev/null || true
    fail "dispatcher --bind 0.0.0.0:$PORT started an exposed listener (still running after 10s grace)"
  fi
  sleep 0.5
  _n=$((_n + 1))
done
wait "$WILD_PID" 2>/dev/null && fail "dispatcher --bind 0.0.0.0:$PORT exited 0" || pass "wildcard dispatcher bind is refused (nonzero exit)"

# A loopback bind serves locally and is the only supported HTTP bind.
export AGENT_RUNNER_STATE_DIR="$SCRATCH/state"
mkdir -p "$AGENT_RUNNER_STATE_DIR"
# clean_env strips AGENT_RUNNER_*; pass the state dir through explicitly.
env -i PATH="$PATH" HOME="$SCRATCH/home" TMPDIR="$SCRATCH/tmp" \
  npm_config_cache="$SCRATCH/cache" npm_config_userconfig="$SCRATCH/empty.npmrc" \
  AGENT_RUNNER_STATE_DIR="$AGENT_RUNNER_STATE_DIR" \
  "$BIN" dispatcher --bind "127.0.0.1:$PORT" >"$SCRATCH/dispatcher.log" 2>&1 &
DISPATCHER_PID=$!
HEALTH=""
# Bounded probe: --max-time caps a stalled peer, --noproxy keeps an ambient
# runner proxy from intercepting the loopback request, and a dead
# dispatcher fails fast (with its log) instead of spinning to the timeout.
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60; do
  if HEALTH=$(curl --max-time 5 --connect-timeout 3 --noproxy '*' -fsS "http://127.0.0.1:$PORT/healthz" 2>/dev/null); then break; fi
  HEALTH=""
  pid_running "$DISPATCHER_PID" || break
  sleep 0.5
done
if [ -z "$HEALTH" ]; then
  echo "--- loopback dispatcher log ---" >&2
  cat "$SCRATCH/dispatcher.log" >&2 2>/dev/null || true
  fail "loopback dispatcher did not serve /healthz"
fi
case "$HEALTH" in *'"ok":true'*) ;; *) fail "unexpected /healthz payload: $HEALTH" ;; esac
stop_bounded "$DISPATCHER_PID"
DISPATCHER_PID=""
pass "loopback dispatcher bind serves /healthz on 127.0.0.1:$PORT"

echo "tack-install: PASS (version $VERSION)"
