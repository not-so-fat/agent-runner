#!/usr/bin/env bash
# Build from tracked files only. Keep both outputs in a private directory.
set -euo pipefail
umask 077
out="${1:-$PWD/.temporal/release}"
mkdir -p "$out"
out=$(cd "$out" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export HOME="$scratch" npm_config_cache="$scratch/cache"
for copy in first second; do
  mkdir "$scratch/$copy"
  git archive HEAD | tar -x -C "$scratch/$copy"
  (cd "$scratch/$copy" && node scripts/check-version.mjs && npm pack --silent)
done
version=$(node -p 'require("./package.json").version')
file="not-so-fat-agent-runner-$version.tgz"
cmp "$scratch/first/$file" "$scratch/second/$file"
cd "$scratch"
echo '{"private":true}' > package.json
npm install --offline --ignore-scripts --no-audit --no-fund "./first/$file"
test "$(node_modules/.bin/agent-runner --version)" = "$version"
test "$(node_modules/.bin/agent-runner protocol)" = "agent-runner/$version"
node --input-type=module -e 'import "@not-so-fat/agent-runner"'
cp "first/$file" "$out/"
cd "$out"
# sha256sum on Linux, shasum -a 256 on macOS (same "<hash>  <file>" format).
if command -v sha256sum >/dev/null 2>&1; then
  sha256sum "$file" | tee "$file.sha256"
else
  shasum -a 256 "$file" | tee "$file.sha256"
fi
