# Releasing @not-so-fat/agent-runner (private tarball)

The package is distributed as a versioned private tarball. It is marked
`"private": true` with restricted publish config and must never be
published to a public registry. Follow this procedure for every release.

## Prerequisites

- Node >= 22.5.0 and npm (`node:sqlite`, used by the `jobs` subpath, was
  added in Node 22.5.0).
- A clean working tree on the release commit.
- The version in `package.json` and `PROTOCOL_VERSION` in
  `src/protocol.js` must match (the test suite asserts the packed version).

## Procedure

1. Bump the version in both places when releasing a new version:

   ```sh
   # package.json: "version"
   # src/protocol.js: PROTOCOL_VERSION
   npm install --package-lock-only   # refresh package-lock.json
   ```

2. Run the focused packaging checks; all three cases must pass:

   ```sh
   node --test test/package.test.mjs
   ```

3. Inspect the exact file list that would ship. It must contain the five
   entry points, the main entry, and the binary:

   ```sh
   npm pack --dry-run --json
   # src/protocol.js src/dispatcher.js src/node.js src/adapters.js
   # src/client.js src/index.js bin/agent-runner.js package.json ...
   ```

4. Build the tarball from a pristine copy of the release commit so file
   timestamps come from the commit, not the local checkout. This makes
   repeated packs of the same commit byte-identical:

   ```sh
   VERSION=0.1.0
   mkdir -p /tmp/agent-runner-release
   git archive HEAD | tar -x -C /tmp/agent-runner-release
   cd /tmp/agent-runner-release
   npm pack
   ls not-so-fat-agent-runner-${VERSION}.tgz
   ```

5. Record the checksum next to the tarball and keep both together:

   ```sh
   sha256sum not-so-fat-agent-runner-${VERSION}.tgz \
     > not-so-fat-agent-runner-${VERSION}.tgz.sha256
   ```

6. Verify reproducibility by packing a second pristine copy and comparing
   checksums; they must match before distribution:

   ```sh
   # repeat step 4 in a second directory, then:
   sha256sum -c not-so-fat-agent-runner-${VERSION}.tgz.sha256
   ```

7. Verify the offline install path in a throwaway consumer directory:

   ```sh
   mkdir -p /tmp/consumer && cd /tmp/consumer
   npm init -y
   npm install --offline --ignore-scripts \
     /path/to/not-so-fat-agent-runner-${VERSION}.tgz
   ./node_modules/.bin/agent-runner --version   # expect: 0.1.0
   ```

8. Distribute the tarball and its `.sha256` file through the private
   channel (internal artifact store or signed transfer). Consumers verify
   with `sha256sum -c` before installing, then install offline as in
   step 7.

## Notes

- The package has zero dependencies, so consumers never need registry
  access to install a tarball.
- Never commit tarballs to git (`*.tgz` is gitignored); the release
  commit plus this procedure reproduces the artifact.
- Tag the release commit with the version (for example `v0.1.0`) after
  the tarball checksum is recorded.
