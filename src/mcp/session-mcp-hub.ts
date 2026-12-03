import { randomBytes, timingSafeEqual } from "node:crypto";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import { fileURLToPath } from "node:url";
import type { ContextPage, OutboundMessage } from "../channel/types.js";
import type { OutputPort, TurnGrant } from "../core/types.js";

export interface McpToolDefinition {
  name: string;
  description: string;
  inputSchema: {
    type: "object";
    properties: Record<string, unknown>;
    required?: string[];
  };
}

export interface McpToolResult {
  content: Array<{ type: "text"; text: string }>;
  isError?: boolean;
}

export interface SessionExtraTool {
  definition: McpToolDefinition;
  handler: (args: Record<string, unknown>, turn: ActiveTurnBinding) => Promise<McpToolResult>;
}

export interface ActiveTurnBinding {
  traceId: string;
  sessionKey: string;
  sessionUuid: string;
  chatId: string;
  anchor: string;
  grant: TurnGrant;
  onSendMessage: (args: {
    text: string;
    replyMode?: OutboundMessage["replyMode"];
    format?: OutboundMessage["format"];
    quoteMsgId?: string;
    imagePath?: string;
    filePath?: string;
  }) => Promise<{ ok: boolean; msgId?: string; skippedReason?: string; error?: string }>;
  onSubmitDraft: (args: {
    text: string;
    reason?: string;
    replyToMsgId?: string;
  }) => Promise<{ ok: boolean; draftId?: string; error?: string }>;
  onWhisperOwner: (args: {
    title?: string;
    text: string;
    urgency?: "low" | "normal" | "high";
  }) => Promise<{ ok: boolean; error?: string }>;
  onRecordState?: (args: {
    key: string;
    value: Record<string, unknown>;
    summary?: string;
  }) => Promise<{ ok: boolean; error?: string }>;
  onGetContext?: (args: {
    cursor?: string;
    limit?: number;
    messageId?: string;
  }) => Promise<ContextPage>;
}

interface RegisteredSession {
  sessionUuid: string;
  token: string;
  allowedOutputPorts: OutputPort[];
  enableGetContext: boolean;
  extraTools: Map<string, SessionExtraTool>;
  activeTurn?: ActiveTurnBinding;
}

export interface SessionMcpEndpoint {
  sessionUuid: string;
  url: string;
  token: string;
  tools: McpToolDefinition[];
}

export function resolveStdioShimPath(): string {
  return fileURLToPath(new URL("./stdio-shim.js", import.meta.url));
}

/**
 * Loopback Session-Scoped MCP Hub:
 * - Binds strictly to `127.0.0.1:<ephemeral>`
 * - Every session gets its own `/mcp/s/<sessionUuid>` endpoint + random per-session Bearer token
 * - Exposes ONLY tools granted by `allowedOutputPorts` (never leaks ungranted ports)
 * - Fail-closed when no active turn is bound to the session
 * - Speaks both lightweight shim REST (`/tools`, `/call`) and standard MCP JSON-RPC 2.0 HTTP
 */
export class SessionMcpHub {
  private server: http.Server | null = null;
  private port = 0;
  private readonly sessions = new Map<string, RegisteredSession>();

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
    allowedOutputPorts: OutputPort[];
    enableGetContext?: boolean;
    extraTools?: SessionExtraTool[];
  }): SessionMcpEndpoint {
    if (!this.server || this.port === 0) {
      throw new Error("SessionMcpHub must be started before registering sessions");
    }

    const existing = this.sessions.get(args.sessionUuid);
    const token = existing?.token ?? randomBytes(24).toString("hex");
    const extraMap = new Map<string, SessionExtraTool>();
    for (const t of args.extraTools ?? []) {
      extraMap.set(t.definition.name, t);
    }

    const entry: RegisteredSession = {
      sessionUuid: args.sessionUuid,
      token,
      allowedOutputPorts: [...args.allowedOutputPorts],
      enableGetContext: Boolean(args.enableGetContext),
      extraTools: extraMap,
      activeTurn: existing?.activeTurn,
    };
    this.sessions.set(args.sessionUuid, entry);

    return {
      sessionUuid: args.sessionUuid,
      url: `http://127.0.0.1:${this.port}/mcp/s/${encodeURIComponent(args.sessionUuid)}`,
      token,
      tools: this.buildToolDefinitions(entry),
    };
  }

  getEndpoint(sessionUuid: string): SessionMcpEndpoint | null {
    const entry = this.sessions.get(sessionUuid);
    if (!entry || !this.server || this.port === 0) return null;
    return {
      sessionUuid: entry.sessionUuid,
      url: `http://127.0.0.1:${this.port}/mcp/s/${encodeURIComponent(entry.sessionUuid)}`,
      token: entry.token,
      tools: this.buildToolDefinitions(entry),
    };
  }

  bindTurn(sessionUuid: string, binding: ActiveTurnBinding): void {
    const entry = this.sessions.get(sessionUuid);
    if (!entry) {
      throw new Error(`SessionMcpHub: session ${sessionUuid} is not registered`);
    }
    entry.activeTurn = binding;
  }

  unbindTurn(sessionUuid: string, traceId?: string): void {
    const entry = this.sessions.get(sessionUuid);
    if (!entry) return;
    if (!traceId || entry.activeTurn?.traceId === traceId) {
      entry.activeTurn = undefined;
    }
  }

  unregisterSession(sessionUuid: string): void {
    this.sessions.delete(sessionUuid);
  }

  /**
   * Direct in-process tool invocation helper (also used by HTTP handlers & unit tests).
   */
  async invokeTool(
    sessionUuid: string,
    name: string,
    args: Record<string, unknown>
  ): Promise<McpToolResult> {
    const entry = this.sessions.get(sessionUuid);
    if (!entry) {
      return errorResult(`session_not_registered:${sessionUuid}`);
    }
    const turn = entry.activeTurn;
    if (!turn) {
      return errorResult("no_active_turn_bound");
    }

    const extra = entry.extraTools.get(name);
    if (extra) {
      try {
        return await extra.handler(args, turn);
      } catch (err) {
        return errorResult(err instanceof Error ? err.message : String(err));
      }
    }

    if (name === "send_message") {
      if (!entry.allowedOutputPorts.includes("direct_reply")) {
        return errorResult("tool_not_granted:send_message");
      }
      const text = typeof args.text === "string" ? args.text : "";
      if (!text.trim() && !args.image_path && !args.file_path) {
        return errorResult("invalid_arguments:text_or_attachment_required");
      }
      const res = await turn.onSendMessage({
        text,
        replyMode: parseReplyMode(args.reply_mode),
        format: args.format === "markdown" ? "markdown" : "text",
        quoteMsgId: typeof args.quote_msg_id === "string" ? args.quote_msg_id : undefined,
        imagePath: typeof args.image_path === "string" ? args.image_path : undefined,
        filePath: typeof args.file_path === "string" ? args.file_path : undefined,
      });
      return res.ok ? okJson(res) : errorResult(res.error ?? "send_message_failed");
    }

    if (name === "submit_draft") {
      if (!entry.allowedOutputPorts.includes("submit_draft")) {
        return errorResult("tool_not_granted:submit_draft");
      }
      const text = typeof args.text === "string" ? args.text.trim() : "";
      if (!text) return errorResult("invalid_arguments:text_required");
      const res = await turn.onSubmitDraft({
        text,
        reason: typeof args.reason === "string" ? args.reason : undefined,
        replyToMsgId: typeof args.reply_to_msg_id === "string" ? args.reply_to_msg_id : undefined,
      });
      return res.ok ? okJson(res) : errorResult(res.error ?? "submit_draft_failed");
    }

    if (name === "whisper_owner") {
      if (!entry.allowedOutputPorts.includes("whisper_owner")) {
        return errorResult("tool_not_granted:whisper_owner");
      }
      const text = typeof args.text === "string" ? args.text.trim() : "";
      if (!text) return errorResult("invalid_arguments:text_required");
      const urgency =
        args.urgency === "low" || args.urgency === "high" ? args.urgency : "normal";
      const res = await turn.onWhisperOwner({
        title: typeof args.title === "string" ? args.title : undefined,
        text,
        urgency,
      });
      return res.ok ? okJson(res) : errorResult(res.error ?? "whisper_owner_failed");
    }

    if (name === "record_state") {
      if (!entry.allowedOutputPorts.includes("record_state")) {
        return errorResult("tool_not_granted:record_state");
      }
      const key = typeof args.key === "string" ? args.key.trim() : "";
      if (!key) return errorResult("invalid_arguments:key_required");
      if (!turn.onRecordState) {
        return errorResult("record_state_handler_unavailable");
      }
      const value =
        args.value && typeof args.value === "object" && !Array.isArray(args.value)
          ? (args.value as Record<string, unknown>)
          : { raw: args.value };
      const res = await turn.onRecordState({
        key,
        value,
        summary: typeof args.summary === "string" ? args.summary : undefined,
      });
      return res.ok ? okJson(res) : errorResult(res.error ?? "record_state_failed");
    }

    if (name === "get_context") {
      if (!entry.enableGetContext || !turn.onGetContext) {
        return errorResult("tool_not_granted:get_context");
      }
      const limit =
        typeof args.limit === "number" && Number.isFinite(args.limit)
          ? Math.max(1, Math.min(50, Math.floor(args.limit)))
          : 20;
      const page = await turn.onGetContext({
        cursor: typeof args.cursor === "string" ? args.cursor : undefined,
        limit,
        messageId: typeof args.message_id === "string" ? args.message_id : undefined,
      });
      return okJson(page);
    }

    return errorResult(`tool_not_granted:${name}`);
  }

  private buildToolDefinitions(entry: RegisteredSession): McpToolDefinition[] {
    const defs: McpToolDefinition[] = [];

    if (entry.allowedOutputPorts.includes("direct_reply")) {
      defs.push({
        name: "send_message",
        description:
          "Send a direct reply to the current authorized chat/thread. Call this instead of relying on raw text output.",
        inputSchema: {
          type: "object",
          properties: {
            text: { type: "string", description: "Message text to send to the current chat." },
            reply_mode: {
              type: "string",
              enum: ["plain", "quote", "thread"],
              description: "How to anchor the reply in the chat.",
            },
            format: { type: "string", enum: ["text", "markdown"] },
            quote_msg_id: { type: "string" },
            image_path: { type: "string" },
            file_path: { type: "string" },
          },
          required: ["text"],
        },
      });
    }

    if (entry.allowedOutputPorts.includes("submit_draft")) {
      defs.push({
        name: "submit_draft",
        description:
          "Submit a suggested reply draft to the Owner for approval. Does NOT post directly to the group.",
        inputSchema: {
          type: "object",
          properties: {
            text: { type: "string", description: "Suggested reply draft text." },
            reason: { type: "string", description: "Brief explanation of why this draft helps." },
            reply_to_msg_id: { type: "string" },
          },
          required: ["text"],
        },
      });
    }

    if (entry.allowedOutputPorts.includes("whisper_owner")) {
      defs.push({
        name: "whisper_owner",
        description:
          "Send a private out-of-band notification directly to the Owner without notifying the source chat.",
        inputSchema: {
          type: "object",
          properties: {
            title: { type: "string" },
            text: { type: "string" },
            urgency: { type: "string", enum: ["low", "normal", "high"] },
          },
          required: ["text"],
        },
      });
    }

    if (entry.allowedOutputPorts.includes("record_state")) {
      defs.push({
        name: "record_state",
        description: "Record structured observation or workflow state without posting to chat.",
        inputSchema: {
          type: "object",
          properties: {
            key: { type: "string" },
            value: { type: "object" },
            summary: { type: "string" },
          },
          required: ["key", "value"],
        },
      });
    }

    if (entry.enableGetContext) {
      defs.push({
        name: "get_context",
        description:
          "Read paginated earlier messages strictly from the CURRENT conversation/thread.",
        inputSchema: {
          type: "object",
          properties: {
            cursor: { type: "string" },
            limit: { type: "number" },
            message_id: { type: "string" },
          },
        },
      });
    }

    for (const extra of entry.extraTools.values()) {
      defs.push(extra.definition);
    }

    return defs;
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
      sendJson(res, 200, { tools: this.buildToolDefinitions(entry) });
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
        sendJson(res, 400, errorResult(err instanceof Error ? err.message : String(err)));
      }
      return;
    }

    // Standard MCP JSON-RPC 2.0 over HTTP (compatible with ACP HTTP MCP transport)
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
              serverInfo: { name: "personal-agent-session-hub", version: "0.1.0" },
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
            result: { tools: this.buildToolDefinitions(entry) },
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

function parseReplyMode(val: unknown): OutboundMessage["replyMode"] {
  if (val === "plain" || val === "quote" || val === "thread") return val;
  return undefined;
}

function okJson(data: unknown): McpToolResult {
  return {
    content: [{ type: "text", text: JSON.stringify(data) }],
  };
}

function errorResult(message: string): McpToolResult {
  return {
    isError: true,
    content: [{ type: "text", text: `Error: ${message}` }],
  };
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
