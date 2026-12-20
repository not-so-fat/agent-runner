#!/usr/bin/env node
// agent-runner CLI. Supports --version and --help only; no service is
// started from the binary in this version.

import { readFileSync } from "node:fs";
import { PROTOCOL_ID, PROTOCOL_VERSION } from "../src/protocol.js";

function packageVersion() {
  try {
    const pkg = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
    return typeof pkg.version === "string" && pkg.version.length > 0
      ? pkg.version
      : PROTOCOL_VERSION;
  } catch {
    return PROTOCOL_VERSION;
  }
}

const VERSION = packageVersion();

const USAGE = `agent-runner ${VERSION}

Usage: agent-runner [--version] [--help]

Commands:
  --version, -v     Print the agent-runner version
  --help, -h        Show this help
  protocol          Print the protocol identifier (agent-runner/<version>)`;

const [command] = process.argv.slice(2);

switch (command) {
  case "--version":
  case "-v":
  case "version":
    console.log(VERSION);
    break;
  case "protocol":
    console.log(PROTOCOL_ID);
    break;
  case "--help":
  case "-h":
  case "help":
  case undefined:
    console.log(USAGE);
    break;
  default:
    console.error(`unknown argument: ${command}\n\n${USAGE}`);
    process.exit(1);
}
