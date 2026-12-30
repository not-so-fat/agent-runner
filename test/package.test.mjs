// Focused packaging checks for @not-so-fat/agent-runner.
//
// Deterministic cases, doubles and virtual time only, no live service
// calls: (1) pack dry-run lists the five entry points and the binary,
// (2) an offline tarball install runs `agent-runner --version` -> the package version,
// (3) the production import graph stays standalone and loading protocol
// starts no service, (4) the release version agrees across the manifest,
// lockfile, protocol, README and CHANGELOG.

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const VERSION = JSON.parse(readFileSync(join(root, "package.json"))).version;

const ENTRY_POINT_FILES = [
  "src/protocol.js",
  "src/dispatcher.js",
  "src/node.js",
  "src/adapters.js",
  "src/client.js",
];
const BINARY_FILE = "bin/agent-runner.js";

function npmEnv(cacheDir) {
  return {
    ...process.env,
    npm_config_cache: cacheDir,
    npm_config_update_notifier: "false",
  };
}

function tempDir(prefix) {
  return mkdtempSync(join(tmpdir(), prefix));
}

test("public manifest is publishable anonymously: MIT, public access, no deps, no install hooks", () => {
  const manifest = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  assert.notEqual(manifest.private, true, "manifest must not be private (npm publish must be possible)");
  assert.equal(manifest.license, "MIT");
  assert.equal(manifest.publishConfig?.access, "public");
  for (const field of ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies"]) {
    const deps = manifest[field];
    assert.ok(!deps || Object.keys(deps).length === 0, `manifest must carry no ${field} (a stranger installs with no private fetches)`);
  }
  for (const hook of ["preinstall", "install", "postinstall", "prepublish", "preprepare", "prepare", "prepack", "postpack"]) {
    assert.equal(manifest.scripts?.[hook], undefined, `manifest must have no install-time script ${hook} (--ignore-scripts compatible)`);
  }
});

test("private owner modules are excluded from the public tarball, exports and dependency graph", () => {
  const manifest = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  // The concerning owner features that remain private (fenced outbox,
  // signed tailnet transport) must not be reachable from the public
  // package at all: no subpath exports for them, no export target naming
  // their files, and no `files` entry that ships the private directory.
  // The Deck MCP endpoint client and standing key store are public core
  // since NOT-1671 (src/deck-mcp.js, src/deck-keys.js), so `./deck-mcp`
  // and `./deck-keys` are exported while the old private names
  // (`./mcp-endpoint`) stay unexported.
  for (const subpath of ["./outbox", "./tailnet", "./mcp-endpoint"]) {
    assert.equal(manifest.exports?.[subpath], undefined, `public manifest must not export ${subpath}`);
  }
  const privateBasenames = new Set(["outbox.js", "tailnet.js", "mcp-endpoint.js", "standing-keys.js"]);
  for (const [subpath, target] of Object.entries(manifest.exports ?? {})) {
    const base = String(target).split("/").at(-1);
    assert.ok(!privateBasenames.has(base), `export ${subpath} must not target private module ${target}`);
  }
  for (const entry of manifest.files ?? []) {
    assert.ok(!String(entry).startsWith("private"), `files must not ship the private directory (${entry})`);
    assert.ok(!privateBasenames.has(String(entry).split("/").at(-1)), `files must not ship a private module (${entry})`);
  }
  for (const field of ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies"]) {
    const deps = manifest[field];
    assert.ok(!deps || Object.keys(deps).length === 0, `manifest must carry no ${field} (private modules are not a dependency)`);
  }
  // The packed payload itself must not contain the private modules or
  // anything from the private/ directory: configuration gating inside a
  // shipped module does not count as exclusion.
  const cacheDir = tempDir("agent-runner-cache-");
  try {
    const out = execFileSync("npm", ["pack", "--dry-run", "--json"], {
      cwd: root,
      encoding: "utf8",
      env: npmEnv(cacheDir),
      timeout: 30_000,
    });
    const [pack] = JSON.parse(out);
    const files = pack.files.map((file) => file.path.replace(/^package\//, ""));
    for (const file of files) {
      assert.ok(!file.startsWith("private/"), `pack must not ship private path ${file}`);
      assert.ok(!privateBasenames.has(file.split("/").at(-1)), `pack must not ship private module ${file}`);
    }
    for (const required of [...ENTRY_POINT_FILES, BINARY_FILE]) {
      assert.ok(files.includes(required), `pack missing public core entry ${required}`);
    }
  } finally {
    rmSync(cacheDir, { recursive: true, force: true });
  }
});

test("release notes do not claim npm publication before the publish job", () => {
  const release = readFileSync(join(root, "scripts/release.mjs"), "utf8");
  // verify runs in the release job, before release.yml's publish job, so
  // its generated notes must not yet claim the package was published to npm.
  assert.ok(!/Published to npm as/.test(release), "release.mjs notes must not claim npm publication before it happens");
  assert.match(release, /release\.yml publish job publishes/, "release.mjs notes must attribute publication to the later publish job");
});

test("packed payload carries no owner data: synthetic fixture deck id, no device/home markers", () => {
  const leaderEdit = JSON.parse(readFileSync(join(root, "contract/vectors/leader-edit.json"), "utf8"));
  assert.equal(leaderEdit.job.deckId, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "golden deck id must be the synthetic fixture UUID");
  const readme = readFileSync(join(root, "README.md"), "utf8");
  assert.ok(!/macbook-pro/i.test(readme), "README must not ship a device-name example");
});

test("HTTP dispatcher listen is loopback-only and rejects exposed binds", async () => {
  const { createRunnerHttpServer } = await import("../src/http.js");
  for (const bind of ["0.0.0.0:0", "[::]:0", "100.64.0.1:0", "192.0.2.1:2210"]) {
    const probe = createRunnerHttpServer({ dispatcher: {}, grants: {}, adminToken: "probe" });
    try {
      await assert.rejects(probe.listen(bind), /loopback/i, `bind ${bind} must be refused as non-loopback`);
    } finally {
      await probe.close();
    }
  }
  const ok = createRunnerHttpServer({ dispatcher: {}, grants: {}, adminToken: "probe" });
  const address = await ok.listen("127.0.0.1:0");
  assert.equal(address.host, "127.0.0.1");
  assert.ok(address.port > 0);
  await ok.close();
});

test("standing Deck key database file is private (0600) on open", async () => {
  const { createDeckKeyStore } = await import("../private/standing-keys.js");
  const { statSync } = await import("node:fs");
  const dir = tempDir("agent-runner-deckkey-mode-");
  try {
    const dbPath = join(dir, "dispatcher.db");
    const store = createDeckKeyStore({ path: dbPath });
    store.set({ deckId: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", key: "adg_probe-key" });
    store.close();
    assert.equal(statSync(dbPath).mode & 0o777, 0o600, "the database holding raw Deck keys must be mode 0600");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("CI runs on draft pull requests so [ci] criteria are judged on every head", () => {
  const ci = readFileSync(join(root, ".github/workflows/ci.yml"), "utf8");
  // Draft PR heads are the reviewable heads in the repair loop; a job-level
  // `if: ...draft != true` gate leaves their checks `skipped`, so no [ci]
  // acceptance criterion can be established from PR check status.
  assert.ok(!/pull_request\.draft/.test(ci), "ci.yml must not gate the test job on draft status");
  assert.match(ci, /pull_request:/, "ci.yml must trigger on pull requests without a draft gate");
});

test("tack-install smoke bounds every network and background wait so a stalled runner fails instead of timing out", () => {
  const script = readFileSync(join(root, "tests/tack-install.sh"), "utf8");
  // The health probe must never wait forever on a peer that accepted the
  // connection (or a runner proxy intercepting loopback): an unbounded curl
  // burns the whole job timeout and CI reports the job as cancelled with
  // no failure log.
  assert.match(script, /curl[^\n]*--max-time/, "health probe curl must carry --max-time");
  assert.match(script, /curl[^\n]*--noproxy/, "health probe curl must bypass any ambient proxy for loopback");
  // Daemon shutdown must be bounded (SIGTERM, poll, SIGKILL), never a bare
  // unbounded wait on a background dispatcher.
  assert.match(script, /kill -9/, "tack-install must SIGKILL a daemon that ignores SIGTERM instead of waiting forever");
  assert.ok(!/wait "\$DISPATCHER_PID"/.test(script), "tack-install must not wait unboundedly on the loopback dispatcher");
  // The CI job itself needs headroom for macOS runner provisioning and
  // setup-node before the script starts; 6 minutes was tight enough that a
  // cold runner cancelled the job.
  for (const file of ["ci.yml", "tack-install-macos.yml"]) {
    const ci = readFileSync(join(root, ".github/workflows", file), "utf8");
    const job = ci.slice(ci.indexOf("tack-install"));
    const timeout = job.match(/timeout-minutes:\s*(\d+)/);
    assert.ok(timeout, `${file} tack-install job must set timeout-minutes`);
    assert.ok(Number(timeout[1]) >= 10, `${file} tack-install timeout-minutes ${timeout[1]} must leave cold-runner headroom (>= 10)`);
  }
});

test("macOS tack-install runs in its own workflow so a never-started macOS runner cannot block the release gate", () => {
  // release.mjs finish/verify gate on the CI workflow (ci.yml) only. Hosted
  // macOS legs on this public repo sat queued with zero steps and were
  // cancelled after 15 minutes on every run on 2026-12-29, so the macOS
  // clean install keeps running and reporting from tack-install-macos.yml
  // while ci.yml stays Ubuntu-only.
  const ci = readFileSync(join(root, ".github/workflows/ci.yml"), "utf8");
  assert.ok(!/macos-latest|runs-on:[^\n]*macos/.test(ci), "ci.yml must not run a macOS job");
  assert.match(ci, /tack-install:[\s\S]*ubuntu-24\.04[\s\S]*bash tests\/tack-install\.sh/, "ci.yml keeps the Ubuntu 24.04 tack-install");
  const mac = readFileSync(join(root, ".github/workflows/tack-install-macos.yml"), "utf8");
  // It runs on the maintainers' own Macs. This repository is public, so a
  // pull request from a fork must never reach that runner.
  assert.match(mac, /runs-on: \[self-hosted, macOS, ARM64\]/, "the macOS tack-install runs on a self-hosted Mac");
  assert.match(mac, /if: github\.event_name != 'pull_request' \|\| github\.event\.pull_request\.head\.repo\.full_name == github\.repository/, "fork pull requests must not run on the self-hosted Mac");
  assert.match(mac, /bash tests\/tack-install\.sh/);
  assert.match(mac, /pull_request:/);
  assert.match(mac, /branches: \[main\]/);
  assert.ok(!/^name: CI$/m.test(mac), "the macOS workflow must not share the CI workflow name");
});

test("test processes start without ambient Runner or Box configuration", () => {
  assert.deepEqual(Object.keys(process.env).filter((key) => /^AGENT_(RUNNER|BOX)_/.test(key)), []);
});

test("npm pack --dry-run lists the five entry points and the binary", () => {
  const cacheDir = tempDir("agent-runner-cache-");
  try {
    const out = execFileSync("npm", ["pack", "--dry-run", "--json"], {
      cwd: root,
      encoding: "utf8",
      env: npmEnv(cacheDir),
      timeout: 30_000,
    });
    const [pack] = JSON.parse(out);
    assert.equal(pack.name, "@not-so-fat/agent-runner");
    assert.equal(pack.version, VERSION);
    // npm versions differ on whether paths carry a leading "package/".
    const files = new Set(
      pack.files.map((file) => file.path.replace(/^package\//, "")),
    );
    for (const entry of [...ENTRY_POINT_FILES, BINARY_FILE, "src/index.js", "package.json"]) {
      assert.ok(files.has(entry), `pack missing ${entry}; got: ${[...files].sort().join(", ")}`);
    }
    // The v2 job contract ships in the package: schema + golden/reject vectors.
    for (const entry of [
      "contract/job.schema.json",
      "contract/vectors/leader-edit.json",
      "contract/vectors/leader-readonly.json",
      "contract/vectors/leader-portable-mac.json",
      "contract/vectors/leader-resume.json",
      "contract/vectors/dealer-developer.json",
      "contract/vectors/dealer-reviewer.json",
      "contract/vectors/reject/labels.json",
      "contract/vectors/reject/deck-name.json",
      "contract/vectors/reject/model-null.json",
      "contract/vectors/reject/model-empty.json",
    ]) {
      assert.ok(files.has(entry), `pack missing ${entry}; got: ${[...files].sort().join(", ")}`);
    }
  } finally {
    rmSync(cacheDir, { recursive: true, force: true });
  }
});

test("offline tarball install prints the package version for agent-runner --version", () => {
  const dir = tempDir("agent-runner-install-");
  const cacheDir = join(dir, "npm-cache");
  try {
    const packOut = execFileSync(
      "npm",
      ["pack", "--json", "--pack-destination", dir],
      { cwd: root, encoding: "utf8", env: npmEnv(cacheDir), timeout: 30_000 },
    );
    const tarball = join(dir, JSON.parse(packOut)[0].filename);

    const consumerDir = join(dir, "consumer");
    mkdirSync(consumerDir, { recursive: true });
    writeFileSync(
      join(consumerDir, "package.json"),
      JSON.stringify({ name: "pack-consumer", version: "0.0.0", private: true, type: "module" }),
    );
    execFileSync(
      "npm",
      ["install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund", tarball],
      { cwd: consumerDir, encoding: "utf8", env: npmEnv(cacheDir), timeout: 30_000 },
    );

    const binPath = join(consumerDir, "node_modules", ".bin", "agent-runner");
    const version = spawnSync(binPath, ["--version"], { cwd: consumerDir, encoding: "utf8" });
    assert.equal(version.status, 0, version.stderr);
    assert.equal(version.stdout.trim(), VERSION);

    const protocol = spawnSync(
      process.execPath,
      [
        "--input-type=module",
        "--eval",
        'import { PROTOCOL_VERSION } from "@not-so-fat/agent-runner/protocol"; process.stdout.write(PROTOCOL_VERSION);',
      ],
      { cwd: consumerDir, encoding: "utf8", timeout: 5_000 },
    );
    assert.equal(protocol.status, 0, protocol.stderr);
    assert.equal(protocol.stdout.trim(), VERSION);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("release version is consistent across manifest, lockfile, protocol, README and CHANGELOG", async () => {
  const lock = JSON.parse(readFileSync(join(root, "package-lock.json"), "utf8"));
  assert.equal(lock.version, VERSION);
  assert.equal(lock.packages[""].version, VERSION);

  const { PROTOCOL_VERSION } = await import("../src/protocol.js");
  assert.equal(PROTOCOL_VERSION, VERSION);

  const readme = readFileSync(join(root, "README.md"), "utf8");
  assert.ok(readme.includes(`(currently \`${VERSION}\`)`), "README must name the current version");
  // Every versioned example the release replaces wholesale (tarball names in
  // the install instructions, the `agent-runner/<version>` protocol banner)
  // must carry the current version too, so a postponed or half-applied bump
  // fails here instead of shipping stale release instructions.
  const tarballVersions = [...readme.matchAll(/not-so-fat-agent-runner-(\d+\.\d+\.\d+)\.tgz/g)].map((m) => m[1]);
  assert.ok(tarballVersions.length > 0, "README must show the current tarball name");
  for (const tarballVersion of tarballVersions) {
    assert.equal(tarballVersion, VERSION, "README tarball examples must name the current version");
  }
  const bannerVersions = [...readme.matchAll(/agent-runner\/(\d+\.\d+\.\d+)/g)].map((m) => m[1]);
  assert.ok(bannerVersions.length > 0, "README must show the current protocol banner");
  for (const bannerVersion of bannerVersions) {
    assert.equal(bannerVersion, VERSION, "README protocol banner must name the current version");
  }

  const changelog = readFileSync(join(root, "CHANGELOG.md"), "utf8");
  assert.ok(changelog.startsWith(`## v${VERSION}\n`), "CHANGELOG must lead with the current release");
});

test("the current release is the next semver step and v0.5.14 documents the placement-label fix", () => {
  const changelog = readFileSync(join(root, "CHANGELOG.md"), "utf8");
  const headings = [...changelog.matchAll(/^## (v\d+\.\d+\.\d+)$/gm)].map((m) => m[1]);
  assert.ok(headings.length > 1, "CHANGELOG must carry both the current and previous releases");
  assert.equal(headings[0], `v${VERSION}`);
  // The bump in this tree must be exactly one semver step (patch, minor or
  // major) beyond the previous released section, i.e. the release is
  // included here rather than postponed to a follow-up: a stale version
  // still equal to the previous release would leave the current section
  // describing older work.
  const [major, minor, patch] = headings[1].slice(1).split(".").map(Number);
  const current = VERSION.split(".").map(Number);
  const successors = [
    [major, minor, patch + 1],
    [major, minor + 1, 0],
    [major + 1, 0, 0],
  ];
  assert.ok(
    successors.some((next) => next.every((part, i) => part === current[i])),
    `v${VERSION} must be the next patch, minor or major after ${headings[1]}`,
  );
  // The placement-label fix shipped in v0.5.14; later releases keep that
  // section rather than repeating it at the top.
  const placementIndex = headings.indexOf("v0.5.14");
  assert.ok(placementIndex >= 0, "CHANGELOG must keep the v0.5.14 section");
  const placementSection = changelog.slice(
    changelog.indexOf("## v0.5.14\n"),
    headings[placementIndex + 1] ? changelog.indexOf(`## ${headings[placementIndex + 1]}\n`) : undefined,
  );
  assert.match(placementSection, /placement labels/i, "v0.5.14 must document the placement-label fix");
  assert.match(placementSection, /host:vps/, "v0.5.14 must name the host:vps pin");
  assert.match(placementSection, /host:mac/, "v0.5.14 must name the host:mac pin");
});

test("production import graph has no forbidden imports and protocol starts no service", async () => {
  const srcDir = join(root, "src");
  const prodFiles = readdirSync(srcDir)
    .filter((name) => name.endsWith(".js"))
    .map((name) => join(srcDir, name));
  prodFiles.push(join(root, "bin", "agent-runner.js"));

  const forbidden = /\b(deck|dealer|box)\b/i;
  const specifierRe =
    /(?:\bfrom\s+|\bimport\s*\(?\s*|\brequire\s*\(\s*)["']([^"']+)["']/g;
  for (const file of prodFiles) {
    const source = readFileSync(file, "utf8");
    for (const match of source.matchAll(specifierRe)) {
      // Same-directory relative specifiers are this package's own modules
      // (e.g. ./deck-mcp.js, public core since NOT-1671), not imports of
      // an owner product; bare/external specifiers naming one are banned.
      if (match[1].startsWith("./")) continue;
      assert.ok(!forbidden.test(match[1]), `${file} imports forbidden specifier: ${match[1]}`);
    }
  }

  const protocolSource = readFileSync(join(srcDir, "protocol.js"), "utf8");
  assert.ok(!/createServer|\.listen\s*\(/.test(protocolSource), "protocol must not start a server");

  // Loading protocol in a fresh process must exit promptly on its own;
  // a started service would hold the event loop and hit the timeout.
  const protocolUrl = new URL("../src/protocol.js", import.meta.url).href;
  const child = spawnSync(
    process.execPath,
    [
      "--input-type=module",
      "--eval",
      `import { PROTOCOL_VERSION } from ${JSON.stringify(protocolUrl)}; process.stdout.write(PROTOCOL_VERSION);`,
    ],
    { cwd: root, encoding: "utf8", timeout: 2_000 },
  );
  assert.equal(child.error, undefined);
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stdout.trim(), VERSION);

  // Virtual-time smoke over doubles: memory adapter + dispatcher + client.
  const now = () => 1_700_000_000_000;
  const { createDispatcher } = await import("../src/dispatcher.js");
  const { createClient } = await import("../src/client.js");
  const { createAdapterRegistry, createMemoryAdapter } = await import("../src/adapters.js");
  const { createNode } = await import("../src/node.js");

  const dispatcher = createDispatcher({ now });
  dispatcher.register("echo", (job) => ({ echo: job.echo }));

  const transport = createMemoryAdapter();
  const registry = createAdapterRegistry();
  registry.register("memory", transport);
  assert.equal(registry.require("memory"), transport);

  const client = createClient({ transport, now });
  const pending = client.request("echo", { echo: 7 });
  const sentMessage = transport.sent.at(-1);
  assert.equal(sentMessage.ts, 1_700_000_000_000);

  const result = await dispatcher.dispatch(sentMessage);
  assert.equal(result.payload.replyTo, sentMessage.id);
  transport.emit(result);
  const resolved = await pending;
  assert.deepEqual(resolved.payload.result, { echo: 7 });
  client.close();

  const node = createNode({ id: "node-1", capabilities: ["echo"], now });
  assert.equal(node.hello().type, "node.hello");
  assert.equal(node.heartbeat().payload.nodeId, "node-1");
  node.start();
  node.stop();
});

test("release.yml publishes the release tarball asset to npm through trusted publishing, no token", () => {
  const manifest = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
  // npm rejects a provenance attestation whose repository.url does not match.
  assert.equal(manifest.repository?.url, "git+https://github.com/not-so-fat/agent-runner.git");
  const release = readFileSync(join(root, ".github/workflows/release.yml"), "utf8");
  const publish = release.slice(release.indexOf("\n  publish:"));
  assert.match(publish, /environment: npm/);
  assert.match(publish, /id-token: write/);
  assert.match(publish, /gh release download/, "publish ships the release asset, it never rebuilds");
  assert.match(publish, /sha256sum -c/);
  assert.match(publish, /npm publish --access public/);
  assert.match(publish, /FILE=\.\/dist\//, "a bare dist/<file> is read as a GitHub owner/repo spec");
  assert.match(release, /provenance=--provenance\n/);
  assert.match(release, /workflow_dispatch:\n\s+inputs:\n\s+tag:/);
  assert.ok(!/NODE_AUTH_TOKEN|NPM_TOKEN|secrets\.NPM/.test(release), "no npm token anywhere");
  assert.ok(!/actions\/checkout/.test(publish), "the publish job runs no repository code");
});
