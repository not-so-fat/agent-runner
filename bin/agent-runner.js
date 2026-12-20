#!/usr/bin/env node
// agent-runner CLI.
//
// Legacy surface (--version/--help/protocol) is unchanged. The submit
// commands (submit, status, list, wait, cancel, resume, transfer,
// retarget, capacity, drain, fleet)
// and the `mcp` stdio server all run through the typed SubmitClient over
// an injected transport. This zero-dependency build ships the v1 fixture
// transport (`--fixture`, built from the golden consumer vectors); owner
// authentication comes from AGENT_RUNNER_GRANT_REFERENCE /
// AGENT_RUNNER_OWNER_ID (or --owner) and is never printed.

import { readFileSync } from "node:fs";
import { GOLDEN_VECTORS, PROTOCOL_ID, PROTOCOL_VERSION } from "../src/protocol.js";
import { createSubmitClient } from "../src/client.js";
import { createFixtureTransport } from "../src/fixture.js";
import { serveMcpStdio } from "../src/mcp.js";

const FIXTURE_NOW = 1_700_000_000_000;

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
       agent-runner <command> [options] --fixture

Commands:
  --version, -v     Print the agent-runner version
  --help, -h        Show this help
  protocol          Print the protocol identifier (agent-runner/<version>)
  submit            Submit a job; prints run ID, queued reason and cursor
  status <runId>    Print a job status snapshot (--cursor also prints events)
  list              List jobs visible to the authenticated owner
  wait <runId>      Block until a terminal status, streaming events
  cancel <runId>    Cancel a job and print its terminal result
  resume <runId>    Print events after --cursor, then the next cursor
  transfer <runId>  Transfer ownership to --to (CAS on --expected-owner)
  retarget <runId>  Retarget the wake handle given by --wake-target
  capacity          Print aggregate node capacity
  drain             Drain a node (default node unless --node)
  fleet             Print the fleet snapshot as JSON (fleet --json);
                    with --events, print fleet health events after --cursor
  mcp               Serve leader MCP tools as JSON-RPC lines on stdio

Submit options:
  --fixture                     Use the in-memory v1 fixture transport
  --fixture-resume-unavailable  (fixture) mark every resume node unavailable
  --job <path|->                Job JSON file (default: golden edit fixture)
  --cursor <cursor>             Resume event reading from this cursor
  --wake-target <ref>           Opaque wake handle, passed through untouched
  --owner <id>                  Authenticated owner id (env AGENT_RUNNER_OWNER_ID)
  --node <id>                   Node to drain
  --to <ownerId>                New owner for transfer
  --expected-owner <ownerId>    Expected current owner for transfer CAS
  --json                        Print JSON (fleet snapshot output)
  --events                      (fleet) print health events after --cursor

Owner credential: AGENT_RUNNER_GRANT_REFERENCE selects the grant reference
for fixture authentication. It is never printed.`;

class CliError extends Error {
  constructor(message, code = "invalid_argument") {
    super(message);
    this.code = code;
  }
}

function parseArgs(argv) {
  const positionals = [];
  const flags = {};
  const valueFlags = new Set(["--cursor", "--job", "--wake-target", "--owner", "--node", "--to", "--expected-owner"]);
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (valueFlags.has(arg)) {
      const value = argv[i + 1];
      if (value === undefined) throw new CliError(`missing value for ${arg}`);
      flags[arg.slice(2)] = value;
      i += 1;
    } else if (arg === "--json") {
      flags.json = true;
    } else if (arg === "--events") {
      flags.events = true;
    } else if (arg === "--fixture") {
      flags.fixture = true;
    } else if (arg === "--fixture-resume-unavailable") {
      flags.fixtureResumeUnavailable = true;
    } else if (arg === "--version" || arg === "--help") {
      positionals.push(arg);
    } else if (arg.startsWith("--")) {
      throw new CliError(`unknown flag: ${arg}`);
    } else {
      positionals.push(arg);
    }
  }
  return { positionals, flags };
}

function fixtureClient({ flags }) {
  const now = () => FIXTURE_NOW;
  const transport = createFixtureTransport({
    now,
    availableResumeNodes: flags.fixtureResumeUnavailable ? [] : undefined,
  });
  const grant = structuredClone(GOLDEN_VECTORS.deckEditGrant);
  const envReference = process.env.AGENT_RUNNER_GRANT_REFERENCE;
  if (envReference) grant.reference = envReference;
  return createSubmitClient({
    transport,
    now,
    grant,
    ownerId: flags.owner ?? process.env.AGENT_RUNNER_OWNER_ID ?? undefined,
  });
}

function submitClient({ flags }) {
  if (!flags.fixture && process.env.AGENT_RUNNER_TRANSPORT !== "fixture") {
    throw new CliError(
      "no transport configured: pass --fixture to use the v1 fixture transport",
      "transport_not_configured",
    );
  }
  return fixtureClient({ flags });
}

function loadJob(spec) {
  if (spec === undefined) return structuredClone(GOLDEN_VECTORS.deckEditJob);
  const text = spec === "-" ? readFileSync(0, "utf8") : readFileSync(spec, "utf8");
  return JSON.parse(text);
}

function print(value) {
  process.stdout.write(`${JSON.stringify(value)}\n`);
}

function requireJobId(positionals, command) {
  const [jobId] = positionals;
  if (!jobId) throw new CliError(`${command} requires a run id argument`);
  return jobId;
}

async function main() {
  const { positionals, flags } = parseArgs(process.argv.slice(2));
  const [command, ...rest] = positionals;

  switch (command) {
    case "--version":
    case "-v":
    case "version":
      console.log(VERSION);
      return 0;
    case "protocol":
      console.log(PROTOCOL_ID);
      return 0;
    case "--help":
    case "-h":
    case "help":
    case undefined:
      console.log(USAGE);
      return 0;
  }

  const known = ["submit", "status", "list", "wait", "cancel", "resume", "transfer", "retarget", "capacity", "drain", "fleet", "mcp"];
  if (!known.includes(command)) {
    console.error(`unknown argument: ${command}\n\n${USAGE}`);
    return 1;
  }

  const client = submitClient({ flags });
  try {
    switch (command) {
      case "submit": {
        const job = loadJob(flags.job);
        print(await client.submit(job, { wakeTarget: flags["wake-target"] }));
        return 0;
      }
      case "status": {
        const jobId = requireJobId(rest, command);
        if (flags.cursor === undefined) {
          print(await client.status(jobId));
        } else {
          // Resume first: it may advance the job, so the snapshot must be
          // the post-resume one (or a status fetched after resume), never
          // a status captured before it.
          const resumed = await client.resume(jobId, { cursor: flags.cursor });
          const base = resumed.status ?? (await client.status(jobId));
          print({ ...base, events: resumed.events, cursor: resumed.cursor });
        }
        return 0;
      }
      case "list":
        print({ jobs: await client.list() });
        return 0;
      case "wait": {
        const jobId = requireJobId(rest, command);
        const terminal = await client.wait(jobId, {
          cursor: flags.cursor,
          onEvent: (event) => print(event),
        });
        print({
          terminal: true,
          jobId: terminal.jobId,
          runId: terminal.runId,
          status: terminal.status,
          reason: terminal.reason,
          seq: terminal.seq,
          cursor: terminal.cursor,
        });
        return terminal.status === "completed" ? 0 : 1;
      }
      case "cancel": {
        const jobId = requireJobId(rest, command);
        print(await client.cancel(jobId));
        return 0;
      }
      case "resume": {
        const jobId = requireJobId(rest, command);
        const resumed = await client.resume(jobId, {
          cursor: flags.cursor,
          wakeTarget: flags["wake-target"],
        });
        for (const event of resumed.events) print(event);
        print({
          jobId,
          runId: jobId,
          cursor: resumed.cursor,
          status: resumed.status ?? null,
        });
        return 0;
      }
      case "transfer": {
        const jobId = requireJobId(rest, command);
        if (!flags.to) throw new CliError("transfer requires --to <ownerId>");
        print(await client.transfer(jobId, {
          newOwnerId: flags.to,
          expectedOwnerId: flags["expected-owner"],
          wakeTarget: flags["wake-target"],
        }));
        return 0;
      }
      case "retarget": {
        const jobId = requireJobId(rest, command);
        if (!flags["wake-target"]) throw new CliError("retarget requires --wake-target <ref>");
        print(await client.retargetCallback(jobId, { wakeTarget: flags["wake-target"] }));
        return 0;
      }
      case "capacity":
        print(await client.capacity());
        return 0;
      case "drain":
        print(await client.drain({ nodeId: flags.node }));
        return 0;
      case "fleet":
        if (flags.events) {
          print(await client.fleetEvents({ cursor: flags.cursor }));
        } else {
          // fleet --json: the snapshot (JSON is this CLI's normal output
          // for every command; --json is accepted explicitly here).
          print(await client.fleet());
        }
        return 0;
      case "mcp":
        await serveMcpStdio({ client });
        return 0;
      default:
        console.error(`unknown argument: ${command}\n\n${USAGE}`);
        return 1;
    }
  } finally {
    if (command !== "mcp") client.close();
  }
}

main().then(
  (code) => {
    process.exitCode = code;
  },
  (error) => {
    const code = error?.code ?? (error instanceof TypeError ? "invalid_argument" : "error");
    const message = error instanceof Error ? error.message : String(error);
    process.stderr.write(`${JSON.stringify({ error: { code, message } })}\n`);
    process.exitCode = 1;
  },
);
