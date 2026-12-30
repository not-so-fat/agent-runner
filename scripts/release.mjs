import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";

const read = file => readFileSync(file, "utf8");
const run = (cmd, ...args) => execFileSync(cmd, args, { stdio: "inherit" });
const get = (cmd, ...args) => execFileSync(cmd, args, { encoding: "utf8" }).trim();
const git = (...args) => get("git", ...args);
const api = path => JSON.parse(get("gh", "api", "repos/{owner}/{repo}/" + path));
const head = () => git("rev-parse", "HEAD");
const main = () => api("commits/main").sha;
const [mode, requested, summary] = process.argv.slice(2);
const current = JSON.parse(read("package.json")).version;
const version = mode === "prepare" ? requested : current;
assert.match(version, /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/);
const tag = "v" + version;
const branch = "release/" + version;
const title = "Release " + tag;

async function green(sha, event, ref) {
  for (let i = 0; i < 90; i++) {
    const { workflow_runs } = api("actions/workflows/ci.yml/runs?event=" + event + "&head_sha=" + sha);
    const ci = workflow_runs.find(r => r.head_branch === ref && r.head_sha === sha);
    if (ci?.status === "completed") {
      assert.equal(ci.conclusion, "success", ci.html_url);
      const { jobs } = api("actions/runs/" + ci.id + "/jobs");
      assert.ok(jobs.some(j => j.name === "test" && j.conclusion === "success"), ci.html_url);
      console.log(ci.html_url, sha);
      return;
    }
    await sleep(10000);
  }
  throw Error("Timed out waiting for CI on " + sha);
}

if (mode === "prepare") {
  assert.ok(summary && !summary.includes("\n"), "Supply a one-line summary");
  assert.equal(git("status", "--porcelain"), "");
  run("git", "fetch", "origin", "main", "--tags");
  assert.equal(head(), main());
  assert.equal(git("tag", "-l", tag), "");
  const previous = git("tag", "--list", "v*", "--merged", "HEAD", "--sort=-version:refname").split("\n")[0];
  if (previous) assert.ok(version.localeCompare(previous.slice(1), "en", { numeric: true }) > 0);
  const history = git("log", "--first-parent", "--format=- %s", previous ? previous + "..HEAD" : "HEAD");
  run("git", "switch", "-c", branch);
  for (const file of ["package.json", "package-lock.json"]) {
    const data = JSON.parse(read(file));
    data.version = version;
    if (file === "package-lock.json") data.packages[""].version = version;
    writeFileSync(file, JSON.stringify(data, null, 2) + "\n");
  }
  for (const file of ["src/protocol.js", "README.md"]) {
    writeFileSync(file, read(file).replaceAll(current, version));
  }
  const old = existsSync("CHANGELOG.md") ? read("CHANGELOG.md") : "";
  writeFileSync("CHANGELOG.md", ("## " + tag + "\n\n" + summary + "\n\n" + history + "\n\n" + old).trimEnd() + "\n");
  run("git", "add", "package.json", "package-lock.json", "src/protocol.js", "README.md", "CHANGELOG.md");
  run("git", "commit", "-m", title, "-m", summary);
  run("npm", "ci", "--dry-run");
  run("npm", "run", "lint");
  run("actionlint");
  run("npm", "test");
  run("npm", "run", "release:smoke");
  assert.equal(git("rev-parse", "HEAD^"), main());
  run("git", "push", "-u", "origin", "HEAD");
  run("gh", "pr", "create", "--base", "main", "--head", branch, "--title", title,
    "--body", "## Summary\n" + summary + "\n\n## Test plan\n- [x] " + head() +
    " passed npm ci --dry-run, npm run lint, actionlint, npm test and npm run release:smoke (two identical packs and offline CLI). No new tests.");
} else if (mode === "finish") {
  assert.equal(git("status", "--porcelain"), "");
  assert.equal(git("branch", "--show-current"), branch);
  const sha = head();
  await green(sha, "pull_request", branch);
  const pr = JSON.parse(get("gh", "pr", "view", "--json", "number,baseRefName,headRefOid"));
  assert.equal(pr.baseRefName, "main");
  assert.equal(pr.headRefOid, sha);
  assert.equal(git("rev-parse", "HEAD^"), main());
  run("gh", "pr", "merge", String(pr.number), "--squash", "--match-head-commit", sha);
  const merged = api("pulls/" + pr.number);
  assert.ok(merged.merged);
  const landed = merged.merge_commit_sha;
  run("git", "fetch", "origin", "main");
  assert.equal(git("rev-parse", landed + "^{tree}"), git("rev-parse", "HEAD^{tree}"));
  run("git", "switch", "--detach", landed);
  await green(landed, "push", "main");
  run("npm", "run", "release:smoke");
  assert.equal(main(), landed);
  run("git", "tag", "-a", tag, landed, "-m", title);
  run("git", "push", "origin", "refs/tags/" + tag);
} else if (mode === "verify") {
  assert.equal(process.env.GITHUB_REF_NAME, tag);
  await green(head(), "push", "main");
  assert.equal(main(), head());
  const notes = read("CHANGELOG.md").split("\n## ")[0].trim();
  assert.ok(notes.startsWith("## " + tag + "\n"));
  const digest = read(".temporal/release/not-so-fat-agent-runner-" + version + ".tgz.sha256");
  writeFileSync(".temporal/notes.md", notes + "\n\nnpm: after this GitHub release, the release.yml publish job publishes the tarball attached here to npm as @not-so-fat/agent-runner (npm trusted publishing, see docs/releasing.md). SHA-256\n\n    " + digest);
} else {
  throw Error("Expected prepare, finish or verify");
}
