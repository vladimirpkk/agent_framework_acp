import { randomBytes, timingSafeEqual } from "node:crypto";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import { fileURLToPath } from "node:url";
import type {
  ActiveToolContext,
  McpToolDefinition,
  McpToolResult,
  SessionMcpEndpoint,
  SessionTool,
} from "./types.js";

interface RegisteredSession {
  sessionUuid: string;
  token: string;
  tools: Map<string, SessionTool>;
  activeContext?: ActiveToolContext;
}

export function resolveStdioShimPath(): string {
  return fileURLToPath(new URL("./stdio-shim.js", import.meta.url));
}

export function mcpOkJson(data: unknown): McpToolResult {
  return { content: [{ type: "text", text: JSON.stringify(data) }] };
}

export function mcpError(message: string): McpToolResult {
  return {
    isError: true,
    content: [{ type: "text", text: `Error: ${message}` }],
  };
}

/**
 * Scenario-agnostic Loopback Session-Scoped MCP Hub:
 * - Binds strictly to `127.0.0.1:<ephemeral>`
 * - Every session gets its own `/mcp/s/<sessionUuid>` endpoint + random Bearer token
 * - Exposes ONLY the `SessionTool[]` registered for that session (zero hardcoded domain tools)
 * - Fail-closed when no active turn is bound to the session
 * - Speaks both shim REST (`/tools`, `/call`) and standard MCP JSON-RPC 2.0 over HTTP
 */
export interface McpToolInvocationEvent {
  traceId: string;
  sessionKey: string;
  sessionUuid: string;
  agent: string;
  toolName: string;
  arguments: Record<string, unknown>;
  result: McpToolResult;
  isError: boolean;
  durationMs: number;
  tsMs: number;
}

export class SessionMcpHub {
  private server: http.Server | null = null;
  private port = 0;
  private readonly sessions = new Map<string, RegisteredSession>();
  private invocationObserver?: (ev: McpToolInvocationEvent) => void;

  setInvocationObserver(fn: ((ev: McpToolInvocationEvent) => void) | undefined): void {
    this.invocationObserver = fn;
  }

  async start(preferredPort = 0): Promise<number> {
    if (this.server) return this.port;

    const server = http.createServer((req, res) => {
      void this.handleRequest(req, res);
    });

    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(preferredPort, "127.0.0.1", () => {
        server.off("error", reject);
        resolve();
      });
    });

    const addr = server.address();
    if (!addr || typeof addr === "string") {
      throw new Error("SessionMcpHub failed to resolve loopback port");
    }
    this.server = server;
    this.port = addr.port;
    return this.port;
  }

  async stop(): Promise<void> {
    if (!this.server) return;
    const srv = this.server;
    this.server = null;
    this.port = 0;
    this.sessions.clear();
    await new Promise<void>((resolve) => srv.close(() => resolve()));
  }

  getPort(): number {
    return this.port;
  }

  registerSession(args: {
    sessionUuid: string;
    tools: SessionTool[];
  }): SessionMcpEndpoint {
    if (!this.server || this.port === 0) {
      throw new Error("SessionMcpHub must be started before registering sessions");
    }

    const existing = this.sessions.get(args.sessionUuid);
    const token = existing?.token ?? randomBytes(24).toString("hex");
    const toolMap = new Map<string, SessionTool>();
    for (const t of args.tools) {
      toolMap.set(t.definition.name, t);
    }

    const entry: RegisteredSession = {
      sessionUuid: args.sessionUuid,
      token,
      tools: toolMap,
      activeContext: existing?.activeContext,
    };
    this.sessions.set(args.sessionUuid, entry);

    return {
      sessionUuid: entry.sessionUuid,
      url: `http://127.0.0.1:${this.port}/mcp/s/${encodeURIComponent(entry.sessionUuid)}`,
      token: entry.token,
      tools: this.getToolDefinitions(entry),
    };
  }

  getEndpoint(sessionUuid: string): SessionMcpEndpoint | null {
    const entry = this.sessions.get(sessionUuid);
    if (!entry || !this.server || this.port === 0) return null;
    return {
      sessionUuid: entry.sessionUuid,
      url: `http://127.0.0.1:${this.port}/mcp/s/${encodeURIComponent(entry.sessionUuid)}`,
      token: entry.token,
      tools: this.getToolDefinitions(entry),
    };
  }

  bindTurn(sessionUuid: string, ctx: ActiveToolContext): void {
    const entry = this.sessions.get(sessionUuid);
    if (!entry) {
      throw new Error(`SessionMcpHub: session ${sessionUuid} is not registered`);
    }
    entry.activeContext = ctx;
  }

  unbindTurn(sessionUuid: string, traceId?: string): void {
    const entry = this.sessions.get(sessionUuid);
    if (!entry) return;
    if (!traceId || entry.activeContext?.traceId === traceId) {
      entry.activeContext = undefined;
    }
  }

  unregisterSession(sessionUuid: string): void {
    this.sessions.delete(sessionUuid);
  }

  async invokeTool(
    sessionUuid: string,
    name: string,
    args: Record<string, unknown>
  ): Promise<McpToolResult> {
    const entry = this.sessions.get(sessionUuid);
    if (!entry) {
      return mcpError(`session_not_registered:${sessionUuid}`);
    }
    const ctx = entry.activeContext;
    if (!ctx) {
      return mcpError("no_active_turn_bound");
    }
    const tool = entry.tools.get(name);
    if (!tool) {
      return mcpError(`tool_not_granted:${name}`);
    }
    const startedAt = Date.now();
    let result: McpToolResult;
    try {
      result = await tool.handler(args, ctx);
    } catch (err) {
      result = mcpError(err instanceof Error ? err.message : String(err));
    }
    if (this.invocationObserver) {
      try {
        this.invocationObserver({
          traceId: ctx.traceId,
          sessionKey: ctx.sessionKey,
          sessionUuid,
          agent: ctx.agent,
          toolName: name,
          arguments: args,
          result,
          isError: Boolean(result.isError),
          durationMs: Date.now() - startedAt,
          tsMs: Date.now(),
        });
      } catch {
        // Never break tool execution on audit observer failure
      }
    }
    return result;
  }

  private getToolDefinitions(entry: RegisteredSession): McpToolDefinition[] {
    return [...entry.tools.values()].map((t) => t.definition);
  }

  private async handleRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const match = url.pathname.match(/^\/mcp\/s\/([^/]+)(?:\/(tools|call))?$/);
    if (!match) {
      sendJson(res, 404, { error: "not_found" });
      return;
    }

    const sessionUuid = decodeURIComponent(match[1]!);
    const subRoute = match[2];
    const entry = this.sessions.get(sessionUuid);
    if (!entry) {
      sendJson(res, 404, { error: "session_not_found" });
      return;
    }

    if (!verifyBearer(req.headers.authorization, entry.token)) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }

    if (req.method === "GET" && subRoute === "tools") {
      sendJson(res, 200, { tools: this.getToolDefinitions(entry) });
      return;
    }

    if (req.method === "POST" && subRoute === "call") {
      try {
        const body = (await readJsonBody(req)) as {
          name?: string;
          arguments?: Record<string, unknown>;
        };
        const name = typeof body.name === "string" ? body.name : "";
        const args =
          body.arguments && typeof body.arguments === "object" ? body.arguments : {};
        const result = await this.invokeTool(sessionUuid, name, args);
        sendJson(res, 200, result);
      } catch (err) {
        sendJson(res, 400, mcpError(err instanceof Error ? err.message : String(err)));
      }
      return;
    }

    // Standard MCP JSON-RPC 2.0 over HTTP
    if (req.method === "POST" && !subRoute) {
      try {
        const rpc = (await readJsonBody(req)) as {
          jsonrpc?: string;
          id?: string | number | null;
          method?: string;
          params?: Record<string, unknown>;
        };
        const id = rpc.id ?? null;
        if (rpc.method === "initialize") {
          sendJson(res, 200, {
            jsonrpc: "2.0",
            id,
            result: {
              protocolVersion: "2025-03-26",
              capabilities: { tools: {} },
              serverInfo: { name: "acp-session-mcp-hub", version: "0.2.0" },
            },
          });
          return;
        }
        if (rpc.method === "notifications/initialized") {
          res.writeHead(202);
          res.end();
          return;
        }
        if (rpc.method === "ping") {
          sendJson(res, 200, { jsonrpc: "2.0", id, result: {} });
          return;
        }
        if (rpc.method === "tools/list") {
          sendJson(res, 200, {
            jsonrpc: "2.0",
            id,
            result: { tools: this.getToolDefinitions(entry) },
          });
          return;
        }
        if (rpc.method === "tools/call") {
          const name = typeof rpc.params?.name === "string" ? rpc.params.name : "";
          const args =
            rpc.params?.arguments && typeof rpc.params.arguments === "object"
              ? (rpc.params.arguments as Record<string, unknown>)
              : {};
          const result = await this.invokeTool(sessionUuid, name, args);
          sendJson(res, 200, { jsonrpc: "2.0", id, result });
          return;
        }
        sendJson(res, 200, {
          jsonrpc: "2.0",
          id,
          error: { code: -32601, message: `Method not found: ${String(rpc.method)}` },
        });
      } catch (err) {
        sendJson(res, 400, {
          jsonrpc: "2.0",
          id: null,
          error: { code: -32700, message: err instanceof Error ? err.message : String(err) },
        });
      }
      return;
    }

    sendJson(res, 405, { error: "method_not_allowed" });
  }
}

function verifyBearer(header: string | undefined, expectedToken: string): boolean {
  if (!header || !header.startsWith("Bearer ")) return false;
  const provided = Buffer.from(header.slice("Bearer ".length), "utf8");
  const expected = Buffer.from(expectedToken, "utf8");
  if (provided.length !== expected.length) return false;
  return timingSafeEqual(provided, expected);
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(payload),
  });
  res.end(payload);
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > 2 * 1024 * 1024) {
      throw new Error("request_body_too_large");
    }
    chunks.push(buf);
  }
  const raw = Buffer.concat(chunks).toString("utf8");
  return raw.trim() ? JSON.parse(raw) : {};
}
