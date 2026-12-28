import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { PROTOCOL_VERSION } from "../src/protocol.js";

const manifest = JSON.parse(readFileSync("package.json"));
const lock = JSON.parse(readFileSync("package-lock.json"));
assert.notEqual(manifest.private, true, "package must be publishable to npm");
assert.equal(manifest.publishConfig.access, "public");
assert.equal(manifest.license, "MIT");
for (const field of ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies"]) {
  const deps = manifest[field];
  assert.ok(!deps || Object.keys(deps).length === 0, `manifest must carry no ${field}`);
}
for (const hook of ["preinstall", "install", "postinstall", "prepublish", "preprepare", "prepare", "prepack", "postpack"]) {
  assert.equal(manifest.scripts?.[hook], undefined, `manifest must have no install-time script ${hook}`);
}
assert.match(manifest.version, /^\d+\.\d+\.\d+$/);
for (const version of [lock.version, lock.packages[""].version, PROTOCOL_VERSION]) {
  assert.equal(version, manifest.version);
}
if (process.argv[2]) assert.equal(process.argv[2], "v" + manifest.version);
