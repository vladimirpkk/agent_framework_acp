#!/usr/bin/env node
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";

/**
 * Thin stdio MCP shim that bridges any stdio-only ACP worker (e.g. `agy acp`, `codex-acp`)
 * to the host process's loopback `SessionMcpHub`.
 *
 * Environment variables injected by AcpClientManager during `session/new`:
 * - ACP_MCP_HUB_URL: http://127.0.0.1:<port>/mcp/s/<sessionUuid>
 * - ACP_MCP_SESSION_TOKEN: per-session random Bearer token
 */
async function main(): Promise<void> {
  const hubUrl = process.env.ACP_MCP_HUB_URL;
  const token = process.env.ACP_MCP_SESSION_TOKEN;

  if (!hubUrl || !token) {
    process.stderr.write("[stdio-shim] Missing ACP_MCP_HUB_URL or ACP_MCP_SESSION_TOKEN\n");
    process.exit(1);
  }

  const server = new Server(
    { name: "personal-agent-session-hub", version: "0.1.0" },
    { capabilities: { tools: {} } }
  );

  server.setRequestHandler(ListToolsRequestSchema, async () => {
    const resp = await fetch(`${hubUrl}/tools`, {
      method: "GET",
      headers: { authorization: `Bearer ${token}` },
    });
    if (!resp.ok) {
      throw new Error(`Hub /tools returned HTTP ${resp.status}`);
    }
    const data = (await resp.json()) as { tools?: unknown[] };
    return { tools: Array.isArray(data.tools) ? data.tools : [] };
  });

  server.setRequestHandler(CallToolRequestSchema, async (request) => {
    const resp = await fetch(`${hubUrl}/call`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        name: request.params.name,
        arguments: request.params.arguments ?? {},
      }),
    });
    const data = (await resp.json().catch(() => null)) as {
      content?: Array<{ type: "text"; text: string }>;
      isError?: boolean;
    } | null;

    if (!resp.ok || !data || !Array.isArray(data.content)) {
      return {
        isError: true,
        content: [
          {
            type: "text" as const,
            text: `Error: Hub /call returned HTTP ${resp.status}`,
          },
        ],
      };
    }

    return {
      isError: Boolean(data.isError),
      content: data.content,
    };
  });

  const transport = new StdioServerTransport();
  await server.connect(transport);
}

main().catch((err) => {
  process.stderr.write(`[stdio-shim] Fatal: ${err instanceof Error ? err.message : String(err)}\n`);
  process.exit(1);
});
