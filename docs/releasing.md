# Private tarball releases

Use Linux with Node 22, npm 10, Git, authenticated gh and actionlint.
Start in a clean worktree at current origin/main. Fetch all tags.
Use the approved exact version and a public one-line summary.

1. Run `npm run release:prepare -- X.Y.Z "Summary"`. This creates the
   branch, updates versions and changelog, checks the committed artifact
   and opens one ready PR. Review the generated notes before merging.
2. Run `npm run release:finish` on that branch. It waits for PR CI,
   squash-merges, checks the landed tree, waits for main CI, rebuilds
   and pushes the annotated tag. Watch release.yml through completion.
3. Compare the GitHub Release checksum with the local .temporal/release
   checksum. Transfer both the tarball and its .sha256 file through a
   private channel only. Never publish to a registry or attach the tarball
   to a public release.

To reproduce from the exact tag run `npm run release:smoke`. It builds
two git archives, compares packs and tests a fresh offline installation.
In the receiving directory run `sha256sum -c *.tgz.sha256` against the
trusted checksum and `npm install --offline --ignore-scripts ./not-so-fat-agent-runner-X.Y.Z.tgz`.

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
