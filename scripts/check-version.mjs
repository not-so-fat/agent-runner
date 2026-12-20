import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { PROTOCOL_VERSION } from "../src/protocol.js";

const manifest = JSON.parse(readFileSync("package.json"));
const lock = JSON.parse(readFileSync("package-lock.json"));
assert.equal(manifest.private, true);
assert.equal(manifest.publishConfig.access, "restricted");
assert.match(manifest.version, /^\d+\.\d+\.\d+$/);
for (const version of [lock.version, lock.packages[""].version, PROTOCOL_VERSION]) {
  assert.equal(version, manifest.version);
}
if (process.argv[2]) assert.equal(process.argv[2], "v" + manifest.version);
