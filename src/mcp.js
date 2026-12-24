// Leader MCP tools over a typed SubmitClient.
//
// The handler speaks MCP's JSON-RPC surface (initialize, ping, tools/list,
// tools/call) without requiring a network server: embedders construct a
// handler with an authenticated SubmitClient and feed it request objects,
// or run `serveMcpStdio` for newline-delimited JSON-RPC on stdio. Every
// tool delegates to the same client methods the CLI uses, so CLI and MCP
// submissions land on one job. Tool schemas carry no credential fields:
// owner authentication lives in the client the handler was built with, and
// tool results and errors never echo it.

import { createInterface } from "node:readline";
import { PROTOCOL_VERSION } from "./protocol.js";

export const MCP_PROTOCOL_VERSION = "2024-11-05";

const jobIdSchema = { type: "string", minLength: 1, description: "Job/run id returned by submit_job" };
const cursorSchema = {
  type: "string",
  description: "Opaque v1 cursor from a prior result; reading resumes after it",
};

export const MCP_TOOLS = Object.freeze([
  {
    name: "submit_job",
    description:
      "Submit a v2 job and return its queued acknowledgement (runId, queued reason, cursor). Idempotent per owner and job id: resubmitting the same id returns the same run.",
    inputSchema: {
      type: "object",
      properties: {
        job: { type: "object", description: "v2 job object (see validateJobV2/prepareJobSubmission)" },
        wakeTarget: { description: "Opaque wake handle passed through untouched" },
      },
      required: ["job"],
    },
  },
  {
    name: "job_status",
    description: "Current status snapshot for a job; with cursor, also returns events after it.",
    inputSchema: {
      type: "object",
      properties: { jobId: jobIdSchema, cursor: cursorSchema },
      required: ["jobId"],
    },
  },
  {
    name: "list_jobs",
    description: "Status snapshots for all jobs visible to the authenticated owner.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "wait_job",
    description: "Block until the job reaches a terminal status (streamed, no polling) and return the terminal result.",
    inputSchema: {
      type: "object",
      properties: { jobId: jobIdSchema, cursor: cursorSchema },
      required: ["jobId"],
    },
  },
  {
    name: "cancel_job",
    description: "Cancel a job and return the terminal result actually reached.",
    inputSchema: {
      type: "object",
      properties: { jobId: jobIdSchema },
      required: ["jobId"],
    },
  },
  {
    name: "resume_job",
    description:
      "Resume event reading from a cursor: events after the cursor, the next cursor and current status. Fails with resume_node_unavailable when the resume node is unavailable.",
    inputSchema: {
      type: "object",
      properties: {
        jobId: jobIdSchema,
        cursor: cursorSchema,
        wakeTarget: { description: "Opaque wake handle passed through untouched" },
      },
      required: ["jobId"],
    },
  },
  {
    name: "transfer_job",
    description:
      "Transfer job ownership to a new owner (compare-and-swap on the expected current owner). A supplied wakeTarget retargets any still-pending terminal callback delivery to the new target.",
    inputSchema: {
      type: "object",
      properties: {
        jobId: jobIdSchema,
        newOwnerId: { type: "string", minLength: 1, description: "Owner id receiving the job" },
        expectedOwnerId: { type: "string", minLength: 1, description: "Expected current owner (defaults to the authenticated owner)" },
        wakeTarget: { description: "Opaque wake handle passed through untouched" },
      },
      required: ["jobId", "newOwnerId"],
    },
  },
  {
    name: "retarget_job_callback",
    description:
      "Retarget a job's opaque wake handle so still-pending terminal callback deliveries retry against the new target.",
    inputSchema: {
      type: "object",
      properties: {
        jobId: jobIdSchema,
        wakeTarget: { description: "Opaque wake handle passed through untouched" },
      },
      required: ["jobId", "wakeTarget"],
    },
  },
  {
    name: "job_capacity",
    description: "Aggregate capacity snapshot across enrolled nodes.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "drain_jobs",
    description: "Drain a node (default node when omitted) and report running jobs and capacity.",
    inputSchema: {
      type: "object",
      properties: { nodeId: { type: "string", minLength: 1 } },
    },
  },
  {
    name: "fleet_snapshot",
    description:
      "Fleet snapshot: healthy/drained/offline nodes with running jobs, queued jobs with reasons, and per-account quota counted once per account. Carries no prompts or secrets.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "fleet_health_events",
    description:
      "Deduplicated fleet health events after a cursor (node_lost, login_expired, account_capped; one event per incident). Reading from a cursor after reconnect loses no transition.",
    inputSchema: {
      type: "object",
      properties: { cursor: cursorSchema },
    },
  },
  {
    name: "dealer_stream",
    description: "Dealer stream primitive: replay then stream a job's sequenced events from a cursor until its terminal event.",
    inputSchema: {
      type: "object",
      properties: { jobId: jobIdSchema, cursor: cursorSchema },
      required: ["jobId"],
    },
  },
  {
    name: "dealer_complete",
    description: "Dealer completion primitive: publish an attempt completion and return the terminal result it produces.",
    inputSchema: {
      type: "object",
      properties: {
        completion: { type: "object", description: "v1 attempt completion object" },
        submit: { type: "object", description: "Matching v1 attempt submit, when binding is required" },
        lease: { type: "object", description: "Current lease fence, when binding is required" },
      },
      required: ["completion"],
    },
  },
]);

async function callTool(client, name, args = {}) {
  switch (name) {
    case "submit_job":
      return client.submit(args.job, { wakeTarget: args.wakeTarget });
    case "job_status": {
      if (args.cursor === undefined) return client.status(args.jobId);
      // Resume first: it may advance the job, so the snapshot must be the
      // post-resume one (or a status fetched after resume), never a status
      // captured before it.
      const resumed = await client.resume(args.jobId, { cursor: args.cursor });
      const base = resumed.status ?? (await client.status(args.jobId));
      return { ...base, events: resumed.events, cursor: resumed.cursor };
    }
    case "list_jobs":
      return { jobs: await client.list() };
    case "wait_job":
      return client.wait(args.jobId, { cursor: args.cursor });
    case "cancel_job":
      return client.cancel(args.jobId);
    case "resume_job":
      return client.resume(args.jobId, { cursor: args.cursor, wakeTarget: args.wakeTarget });
    case "transfer_job":
      return client.transfer(args.jobId, {
        newOwnerId: args.newOwnerId,
        expectedOwnerId: args.expectedOwnerId,
        wakeTarget: args.wakeTarget,
      });
    case "retarget_job_callback":
      return client.retargetCallback(args.jobId, { wakeTarget: args.wakeTarget });
    case "job_capacity":
      return client.capacity();
    case "drain_jobs":
      return client.drain({ nodeId: args.nodeId });
    case "fleet_snapshot":
      return client.fleet();
    case "fleet_health_events":
      return client.fleetEvents({ cursor: args.cursor });
    case "dealer_stream":
      return client.stream(args.jobId, { cursor: args.cursor });
    case "dealer_complete":
      return client.completeAttempt(args.completion, { submit: args.submit, lease: args.lease });
    default: {
      const error = new Error(`unknown tool: ${name}`);
      error.code = "unknown_tool";
      throw error;
    }
  }
}

function toolResult(result) {
  return {
    content: [{ type: "text", text: JSON.stringify(result) }],
    structuredContent: result,
    isError: false,
  };
}

function toolError(error) {
  const payload = {
    error: {
      code: error?.code ?? "tool_error",
      message: error instanceof Error ? error.message : String(error),
    },
  };
  return {
    content: [{ type: "text", text: JSON.stringify(payload) }],
    isError: true,
  };
}

/**
 * Create an MCP request handler bound to an authenticated SubmitClient.
 * `handle(request)` resolves to a JSON-RPC response object, or null for
 * notifications (requests without an id).
 */
export function createMcpHandler({ client, serverInfo } = {}) {
  if (!client || typeof client.submit !== "function" || typeof client.wait !== "function") {
    throw new TypeError("MCP handler requires a typed submit client");
  }
  const info = serverInfo ?? { name: "agent-runner", version: PROTOCOL_VERSION };

  async function handle(request) {
    const isNotification = request?.id === undefined;
    const respond = (result) =>
      isNotification ? null : { jsonrpc: "2.0", id: request.id, result };
    const fail = (code, message) =>
      isNotification
        ? null
        : { jsonrpc: "2.0", id: request.id ?? null, error: { code, message } };

    if (!request || typeof request !== "object" || request.jsonrpc !== "2.0" || typeof request.method !== "string") {
      return fail(-32600, "invalid request: expected a JSON-RPC 2.0 request with a method");
    }
    try {
      switch (request.method) {
        case "initialize":
          return respond({
            protocolVersion: request.params?.protocolVersion ?? MCP_PROTOCOL_VERSION,
            capabilities: { tools: {} },
            serverInfo: info,
          });
        case "ping":
          return respond({});
        case "tools/list":
          return respond({ tools: MCP_TOOLS });
        case "tools/call": {
          const name = request.params?.name;
          const args = request.params?.arguments ?? {};
          try {
            return respond(toolResult(await callTool(client, name, args)));
          } catch (error) {
            return respond(toolError(error));
          }
        }
        default:
          return fail(-32601, `method not found: ${request.method}`);
      }
    } catch (error) {
      return fail(-32603, error instanceof Error ? error.message : String(error));
    }
  }

  return { handle, tools: MCP_TOOLS, serverInfo: info };
}

/**
 * Serve MCP requests as newline-delimited JSON-RPC over stdio until EOF.
 * Malformed lines are answered with a parse error and the loop continues.
 */
export async function serveMcpStdio({ client, input = process.stdin, output = process.stdout, serverInfo } = {}) {
  const { handle } = createMcpHandler({ client, serverInfo });
  const lines = createInterface({ input, crlfDelay: Infinity });
  for await (const line of lines) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    let request;
    try {
      request = JSON.parse(trimmed);
    } catch {
      output.write(`${JSON.stringify({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "parse error" } })}\n`);
      continue;
    }
    const response = await handle(request);
    if (response !== null) output.write(`${JSON.stringify(response)}\n`);
  }
}
