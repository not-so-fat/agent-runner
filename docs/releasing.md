# Public npm releases

The package is published publicly to npm under MIT as
`@not-so-fat/agent-runner` (see the redacted
[security review](SECURITY-REVIEW.md) for the reviewed-payload
invariants). Use Linux with Node 22, npm 10, Git, authenticated gh and
actionlint. Start in a clean worktree at current origin/main. Fetch all
tags. Use the approved exact version and a public one-line summary.

1. Run `npm run release:prepare -- X.Y.Z "Summary"`. This creates the
   branch, updates versions and changelog, checks the committed artifact
   and opens one ready PR. Review the generated notes before merging.
2. Run `npm run release:finish` on that branch. It waits for PR CI,
   squash-merges, checks the landed tree, waits for main CI, rebuilds
   and pushes the annotated tag. Watch release.yml through completion.
3. Compare the GitHub Release checksum with the local
   .temporal/release checksum. Publish the reviewed tarball to npm
   (operator step, needs npm credentials — never in CI):
   `npm publish --access public .temporal/release/not-so-fat-agent-runner-X.Y.Z.tgz`.
   Record the version, commit and registry integrity
   (`npm view @not-so-fat/agent-runner@X.Y.Z dist.integrity`) in the
   release PR, then update the owner box `core/versions.env` pins
   through the existing release process and attach fresh-install and
   upgrade evidence for both platforms. **Owner-box pin warning:** the
   public npm tarball deliberately excludes the private owner modules
   (`private/` in the repository: fenced outbox and signed tailnet
   transport). The owner
   box must therefore keep installing agent-runner from a private
   checkout — where `private/` is present and loads automatically —
   not from the public registry tarball, or those configured features
   will refuse to start (`private_module_unavailable`) on upgrade.
   The Deck MCP endpoint client and standing Deck key store are public
   core (`src/deck-mcp.js`, `src/deck-keys.js`) since NOT-1671 and ship
   in the tarball, so the documented Deck binding works from a clean
   public install.

**Never publish or mirror the git history with the npm release.** The
tarball is built from tracked files only (`scripts/pack.sh` archives
`HEAD`); it contains no `.git`, no history, and no author metadata.
Publish the tarball alone. (The public git history predates the npm
release and contains historical identifiers and commit-author metadata;
sanitizing that history would require a clean fresh-root repository and
is a separate operator decision — see SECURITY-REVIEW.md.)

To reproduce from the exact tag run `npm run release:smoke`. It builds
two git archives, compares packs and tests a fresh offline installation.
In the receiving directory run `sha256sum -c *.tgz.sha256` against the
trusted checksum and `npm install --offline --ignore-scripts ./not-so-fat-agent-runner-X.Y.Z.tgz`
(or install from the public registry the same way). A stranger's clean
install — no credentials, empty cache, no owner configuration — is
gated by `bash tests/tack-install.sh` in CI on Ubuntu 24.04 (ci.yml, the
release gate) and macOS (tack-install-macos.yml, reported but not gating:
it runs on the maintainers' own Macs through a self-hosted runner, for main
and same-repository branches only, never for a fork).

## v0.5.14 prepared at the NOT-1363 tip

0.5.14 is consistent across `package.json`, `package-lock.json`,
`src/protocol.js`, `README.md` and `CHANGELOG.md` (exactly one patch
beyond v0.5.13, enforced by `test/package.test.mjs`) and ships the
placement-label fix: dispatcher legacy claims enforce explicit job
placement labels for every node kind. Finish the release only after
this branch squash-merges to main, via step 2 above: `release:finish`
tags the landed main commit, and release.yml runs check-version,
`npm run lint`, `npm test`, `npm run release:smoke` (two identical
packs, offline CLI install, tarball + SHA-256 under `.temporal/release`)
and publishes the release notes with that checksum. Do not push a
`v0.5.14` tag pointing at the pre-merge branch tip instead:
`scripts/release.mjs verify` asserts the tagged commit is current
main, so a branch-tip tag would fail the release workflow rather than
produce the asset and checksum.
