import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { Readable, Writable } from "node:stream";
import {
  client,
  ndJsonStream,
  PROTOCOL_VERSION,
  type ClientConnection,
  type McpServer,
} from "@agentclientprotocol/sdk";
import type { ObservabilityBus } from "../admin/event-bus.js";
import { RUNTIME_INPUT_PROVENANCE_PROTOCOL } from "../core/provenance.js";
import type { TurnGrant } from "../core/types.js";
import { resolveStdioShimPath, type SessionMcpEndpoint } from "../mcp/session-mcp-hub.js";
import { PermissionBroker, type AcpPermissionOption } from "./permission-broker.js";
import type {
  AcpBackend,
  AcpExternalMcpServer,
  AcpPastSessionSummary,
  AcpSessionHandle,
  AcpTurnInput,
  AcpTurnResult,
  AcpWorkerConfig,
  AcpWorkerStatus,
} from "./types.js";

interface ActiveTurnRouting {
  traceId: string;
  sessionKey: string;
  grant: TurnGrant;
  chunks: string[];
}

interface WorkerRuntime {
  config: AcpWorkerConfig;
  child: ChildProcessWithoutNullStreams;
  connection: ClientConnection;
  agentName?: string;
  agentVersion?: string;
  loadSessionSupported: boolean;
  listSessionsSupported: boolean;
  httpMcpSupported: boolean;
  /** Sessions currently alive inside this worker process (acpSessionId -> metadata). */
  loadedSessions: Set<string>;
  /** Currently executing turn per acpSessionId (for routing session/update & permission requests). */
  activeTurns: Map<string, ActiveTurnRouting>;
  stderrTail: string[];
  closed: boolean;
}

export interface AcpClientManagerOptions {
  workers: AcpWorkerConfig[];
  observability?: ObservabilityBus;
  permissionBroker?: PermissionBroker;
  /** Path to compiled stdio-shim.js. Defaults to sibling `dist/mcp/stdio-shim.js`. */
  stdioShimPath?: string;
  clientInfo?: { name: string; version: string };
}

/**
 * Multi-Agent ACP Client Manager powered by `@agentclientprotocol/sdk`:
 * - Spawns and supervises peer ACP worker processes (`agy acp`, `codex-acp`, `claude-agent-acp`, etc.)
 *   over native local stdio NDJSON streams.
 * - Normalizes `session/update` events into `NormalizedAgentEvent` for `ObservabilityBus`.
 * - Bridges `session/request_permission` through `PermissionBroker`.
 * - Handles `session/new`, cross-process `session/load` resume with automatic rebuild fallback,
 *   `session/set_config_option` (mode/model), `session/cancel` + hard kill fallback, and `session/list`.
 */
export class AcpClientManager implements AcpBackend {
  private readonly configs = new Map<string, AcpWorkerConfig>();
  private readonly workers = new Map<string, WorkerRuntime>();
  private readonly startingWorkers = new Map<string, Promise<WorkerRuntime>>();
  private readonly permissionBroker: PermissionBroker;
  private readonly stdioShimPath: string;
  private readonly clientInfo: { name: string; version: string };

  constructor(private readonly opts: AcpClientManagerOptions) {
    for (const w of opts.workers) {
      this.configs.set(w.id, w);
    }
    this.permissionBroker =
      opts.permissionBroker ??
      new PermissionBroker({ observability: opts.observability });
    this.stdioShimPath = opts.stdioShimPath ?? resolveStdioShimPath();
    this.clientInfo = opts.clientInfo ?? {
      name: "agent-framework-acp",
      version: "0.1.0",
    };
  }

  getPermissionBroker(): PermissionBroker {
    return this.permissionBroker;
  }

  getWorkerStatuses(): AcpWorkerStatus[] {
    return [...this.configs.keys()].map((id) => {
      const rt = this.workers.get(id);
      if (!rt || rt.closed) {
        return {
          id,
          running: false,
          loadSessionSupported: false,
          listSessionsSupported: false,
          httpMcpSupported: false,
          activeSessions: 0,
        };
      }
      return {
        id,
        running: true,
        pid: rt.child.pid,
        agentName: rt.agentName,
        agentVersion: rt.agentVersion,
        loadSessionSupported: rt.loadSessionSupported,
        listSessionsSupported: rt.listSessionsSupported,
        httpMcpSupported: rt.httpMcpSupported,
        activeSessions: rt.loadedSessions.size,
      };
    });
  }

  async ensureSession(args: {
    workerId: string;
    sessionKey: string;
    sessionUuid: string;
    grant: TurnGrant;
    mcpEndpoint: SessionMcpEndpoint;
    existingAcpSessionId?: string;
    cwd?: string;
  }): Promise<AcpSessionHandle> {
    const rt = await this.ensureWorker(args.workerId);
    const cwd = args.cwd ?? rt.config.cwd ?? process.cwd();

    if (args.existingAcpSessionId && rt.loadedSessions.has(args.existingAcpSessionId)) {
      return {
        workerId: args.workerId,
        sessionKey: args.sessionKey,
        sessionUuid: args.sessionUuid,
        acpSessionId: args.existingAcpSessionId,
        resumed: false,
        rebuilt: false,
      };
    }

    const mcpServers = this.buildMcpServers(rt, args.mcpEndpoint, args.grant);

    // Try cross-process `session/load` when we have a persisted acpSessionId
    if (args.existingAcpSessionId && rt.loadSessionSupported) {
      try {
        const loadRes = (await rt.connection.agent.request("session/load", {
          sessionId: args.existingAcpSessionId,
          cwd,
          mcpServers,
        })) as { configOptions?: Array<{ id: string }> };
        rt.loadedSessions.add(args.existingAcpSessionId);
        await this.applyConfigOptions(rt, args.existingAcpSessionId, args.grant, loadRes?.configOptions);
        return {
          workerId: args.workerId,
          sessionKey: args.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: args.existingAcpSessionId,
          resumed: true,
          rebuilt: false,
        };
      } catch {
        // Fall through cleanly to session/new and flag rebuilt=true
      }
    }

    const created = (await rt.connection.agent.request("session/new", {
      cwd,
      mcpServers,
    })) as { sessionId: string; configOptions?: Array<{ id: string }> };

    rt.loadedSessions.add(created.sessionId);
    await this.applyConfigOptions(rt, created.sessionId, args.grant, created.configOptions);

    return {
      workerId: args.workerId,
      sessionKey: args.sessionKey,
      sessionUuid: args.sessionUuid,
      acpSessionId: created.sessionId,
      resumed: false,
      rebuilt: Boolean(args.existingAcpSessionId),
    };
  }

  async runTurn(input: AcpTurnInput, signal?: AbortSignal): Promise<AcpTurnResult> {
    const rt = await this.ensureWorker(input.handle.workerId);
    const sessionId = input.handle.acpSessionId;

    const routing: ActiveTurnRouting = {
      traceId: input.traceId,
      sessionKey: input.handle.sessionKey,
      grant: input.grant,
      chunks: [],
    };
    rt.activeTurns.set(sessionId, routing);

    const promptText = buildPromptText(input, rt.config.systemPrompt);
    let cancelSent = false;
    let hardKillTimer: ReturnType<typeof setTimeout> | undefined;

    const onAbort = () => {
      if (cancelSent) return;
      cancelSent = true;
      void rt.connection.agent.notify("session/cancel", { sessionId }).catch(() => undefined);
      const graceMs = rt.config.cancelGraceMs ?? 3_000;
      hardKillTimer = setTimeout(() => {
        if (!rt.closed) {
          this.forceKillWorker(input.handle.workerId, rt);
        }
      }, graceMs);
    };

    if (signal?.aborted) {
      rt.activeTurns.delete(sessionId);
      return { stopReason: "cancelled", assistantText: "", cancelled: true };
    }
    signal?.addEventListener("abort", onAbort, { once: true });

    try {
      const res = (await rt.connection.agent.request("session/prompt", {
        sessionId,
        prompt: [{ type: "text", text: promptText }],
      })) as { stopReason?: string };

      const stopReason = String(res?.stopReason ?? "end_turn");
      return {
        stopReason,
        assistantText: routing.chunks.join(""),
        cancelled: cancelSent || stopReason === "cancelled",
      };
    } catch (err) {
      if (cancelSent || signal?.aborted) {
        return {
          stopReason: "cancelled",
          assistantText: routing.chunks.join(""),
          cancelled: true,
        };
      }
      throw err;
    } finally {
      if (hardKillTimer) clearTimeout(hardKillTimer);
      signal?.removeEventListener("abort", onAbort);
      rt.activeTurns.delete(sessionId);
    }
  }

  async listPastSessions(workerId: string, cwd?: string): Promise<AcpPastSessionSummary[]> {
    const rt = await this.ensureWorker(workerId);
    if (!rt.listSessionsSupported) return [];

    try {
      const res = (await rt.connection.agent.request("session/list", {
        cwd: cwd ?? rt.config.cwd,
      })) as {
        sessions?: Array<{
          sessionId: string;
          title?: string | null;
          cwd?: string;
          updatedAt?: string | null;
        }>;
      };
      return (res.sessions ?? []).map((s) => ({
        acpSessionId: s.sessionId,
        workerId,
        title: s.title ?? undefined,
        cwd: s.cwd,
        updatedAt: s.updatedAt ?? undefined,
      }));
    } catch {
      return [];
    }
  }

  async shutdown(): Promise<void> {
    this.permissionBroker.cancelAll();
    const entries = [...this.workers.entries()];
    this.workers.clear();
    for (const [id, rt] of entries) {
      this.forceKillWorker(id, rt);
    }
  }

  private async ensureWorker(workerId: string): Promise<WorkerRuntime> {
    const existing = this.workers.get(workerId);
    if (existing && !existing.closed) return existing;

    const inflight = this.startingWorkers.get(workerId);
    if (inflight) return inflight;

    const config = this.configs.get(workerId);
    if (!config) {
      throw new Error(`Unknown ACP worker "${workerId}". Configured workers: [${[...this.configs.keys()].join(", ")}]`);
    }

    const startPromise = this.spawnAndInitialize(config).finally(() => {
      this.startingWorkers.delete(workerId);
    });
    this.startingWorkers.set(workerId, startPromise);
    return startPromise;
  }

  private async spawnAndInitialize(config: AcpWorkerConfig): Promise<WorkerRuntime> {
    const child = spawn(config.command, config.args ?? [], {
      cwd: config.cwd ?? process.cwd(),
      env: { ...process.env, ...(config.env ?? {}) },
      stdio: ["pipe", "pipe", "pipe"],
      detached: process.platform !== "win32",
    });

    const stderrTail: string[] = [];
    child.stderr.on("data", (chunk: Buffer) => {
      for (const line of chunk.toString("utf8").split("\n")) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        stderrTail.push(trimmed);
        if (stderrTail.length > 40) stderrTail.shift();
      }
    });

    const runtimeRef: { current?: WorkerRuntime } = {};

    const app = client()
      .onRequest("session/request_permission", async ({ params }) => {
        const rt = runtimeRef.current;
        const p = params as {
          sessionId?: string;
          toolCall?: { title?: string; kind?: string };
          options?: AcpPermissionOption[];
        };
        const sessionId = p?.sessionId ?? "";
        const active = rt?.activeTurns.get(sessionId);
        const options = Array.isArray(p?.options) ? p.options : [];

        if (!active) {
          // No active turn mapped: fail closed
          const deny = options.find((o) => o.kind === "reject_once" || o.kind === "reject_always");
          return {
            outcome: deny
              ? { outcome: "selected" as const, optionId: deny.optionId }
              : { outcome: "cancelled" as const },
          };
        }

        return this.permissionBroker.handleRequest({
          workerId: config.id,
          acpSessionId: sessionId,
          sessionKey: active.sessionKey,
          traceId: active.traceId,
          grant: active.grant,
          toolTitle: p?.toolCall?.title ?? p?.toolCall?.kind ?? "unknown_tool",
          toolKind: p?.toolCall?.kind,
          options,
        });
      })
      .onNotification("session/update", ({ params }) => {
        const rt = runtimeRef.current;
        if (!rt) return;
        const p = params as { sessionId?: string; update?: Record<string, unknown> };
        const sessionId = p?.sessionId ?? "";
        const active = rt.activeTurns.get(sessionId);
        if (!active || !p?.update) return;
        this.handleSessionUpdate(config.id, active, p.update);
      });

    const stream = ndJsonStream(
      Writable.toWeb(child.stdin) as WritableStream<Uint8Array>,
      Readable.toWeb(child.stdout) as ReadableStream<Uint8Array>
    );

    const connection = app.connect(stream);

    const init = (await connection.agent.request("initialize", {
      protocolVersion: PROTOCOL_VERSION,
      clientCapabilities: {
        fs: { readTextFile: false, writeTextFile: false },
        terminal: false,
      },
      clientInfo: this.clientInfo,
    })) as {
      agentInfo?: { name?: string; version?: string };
      agentCapabilities?: {
        loadSession?: boolean;
        mcpCapabilities?: { http?: boolean; sse?: boolean };
        sessionCapabilities?: { list?: unknown };
      };
    };

    const rt: WorkerRuntime = {
      config,
      child,
      connection,
      agentName: init.agentInfo?.name,
      agentVersion: init.agentInfo?.version,
      loadSessionSupported: Boolean(init.agentCapabilities?.loadSession),
      listSessionsSupported: Boolean(init.agentCapabilities?.sessionCapabilities?.list),
      httpMcpSupported: Boolean(init.agentCapabilities?.mcpCapabilities?.http),
      loadedSessions: new Set(),
      activeTurns: new Map(),
      stderrTail,
      closed: false,
    };
    runtimeRef.current = rt;

    const markClosed = () => {
      rt.closed = true;
      rt.loadedSessions.clear();
      if (this.workers.get(config.id) === rt) {
        this.workers.delete(config.id);
      }
    };
    child.once("exit", markClosed);
    child.once("error", markClosed);
    void connection.closed.finally(markClosed);

    this.workers.set(config.id, rt);
    return rt;
  }

  private buildMcpServers(
    rt: WorkerRuntime,
    endpoint: SessionMcpEndpoint,
    grant: TurnGrant
  ): McpServer[] {
    const servers: McpServer[] = [];
    const pref = rt.config.mcpTransport ?? "auto";
    const useHttp = pref === "http" && rt.httpMcpSupported;

    if (useHttp) {
      servers.push({
        type: "http",
        name: "personal_agent_hub",
        url: endpoint.url,
        headers: [{ name: "Authorization", value: `Bearer ${endpoint.token}` }],
      });
    } else {
      servers.push({
        name: "personal_agent_hub",
        command: process.execPath,
        args: [this.stdioShimPath],
        env: [
          { name: "ACP_MCP_HUB_URL", value: endpoint.url },
          { name: "ACP_MCP_SESSION_TOKEN", value: endpoint.token },
        ],
      });
    }

    const extras: AcpExternalMcpServer[] = rt.config.extraMcpServersProvider?.(grant) ?? [];
    for (const ex of extras) {
      if (ex.transport === "http" && ex.url && rt.httpMcpSupported) {
        servers.push({
          type: "http",
          name: ex.name,
          url: ex.url,
          headers: Object.entries(ex.headers ?? {}).map(([name, value]) => ({ name, value })),
        });
      } else if (ex.transport === "stdio" && ex.command) {
        servers.push({
          name: ex.name,
          command: ex.command,
          args: ex.args ?? [],
          env: Object.entries(ex.env ?? {}).map(([name, value]) => ({ name, value })),
        });
      }
    }

    return servers;
  }

  private async applyConfigOptions(
    rt: WorkerRuntime,
    sessionId: string,
    grant: TurnGrant,
    availableOptions?: Array<{ id: string }>
  ): Promise<void> {
    const availableIds = new Set((availableOptions ?? []).map((o) => o.id));
    const desiredMode = grant.agentMode ?? rt.config.defaultMode;
    const desiredModel = grant.model ?? rt.config.defaultModel;

    if (desiredMode && (availableIds.size === 0 || availableIds.has("mode"))) {
      try {
        await rt.connection.agent.request("session/set_config_option", {
          sessionId,
          configId: "mode",
          value: desiredMode,
        });
      } catch {
        // Best-effort: some ACP workers reject unknown mode names
      }
    }

    if (desiredModel && (availableIds.size === 0 || availableIds.has("model"))) {
      try {
        await rt.connection.agent.request("session/set_config_option", {
          sessionId,
          configId: "model",
          value: desiredModel,
        });
      } catch {
        // Best-effort
      }
    }
  }

  private handleSessionUpdate(
    workerId: string,
    active: ActiveTurnRouting,
    update: Record<string, unknown>
  ): void {
    const type = String(update.sessionUpdate ?? "");
    const now = Date.now();

    if (type === "agent_message_chunk") {
      const text = extractContentText(update.content);
      if (text) {
        active.chunks.push(text);
        this.opts.observability?.emit({
          kind: "message_chunk",
          traceId: active.traceId,
          sessionKey: active.sessionKey,
          agent: workerId,
          text,
          ts: now,
        });
      }
      return;
    }

    if (type === "agent_thought_chunk") {
      const text = extractContentText(update.content);
      if (text) {
        this.opts.observability?.emit({
          kind: "thought_chunk",
          traceId: active.traceId,
          sessionKey: active.sessionKey,
          agent: workerId,
          text,
          ts: now,
        });
      }
      return;
    }

    if (type === "tool_call") {
      this.opts.observability?.emit({
        kind: "tool_start",
        traceId: active.traceId,
        sessionKey: active.sessionKey,
        agent: workerId,
        toolCallId: typeof update.toolCallId === "string" ? update.toolCallId : undefined,
        title: String(update.title ?? update.kind ?? "tool"),
        toolKind: typeof update.kind === "string" ? update.kind : undefined,
        ts: now,
      });
      return;
    }

    if (type === "tool_call_update") {
      this.opts.observability?.emit({
        kind: "tool_update",
        traceId: active.traceId,
        sessionKey: active.sessionKey,
        agent: workerId,
        toolCallId: typeof update.toolCallId === "string" ? update.toolCallId : undefined,
        status: String(update.status ?? "unknown"),
        title: typeof update.title === "string" ? update.title : undefined,
        ts: now,
      });
      return;
    }

    if (type === "usage_update") {
      this.opts.observability?.emit({
        kind: "usage",
        traceId: active.traceId,
        sessionKey: active.sessionKey,
        agent: workerId,
        used: typeof update.used === "number" ? update.used : undefined,
        size: typeof update.size === "number" ? update.size : undefined,
        ts: now,
      });
    }
  }

  private forceKillWorker(workerId: string, rt: WorkerRuntime): void {
    rt.closed = true;
    rt.loadedSessions.clear();
    if (this.workers.get(workerId) === rt) {
      this.workers.delete(workerId);
    }
    try {
      rt.connection.close();
    } catch {
      // Ignore
    }
    const pid = rt.child.pid;
    if (pid) {
      try {
        if (process.platform !== "win32") {
          process.kill(-pid, "SIGTERM");
        } else {
          rt.child.kill("SIGTERM");
        }
      } catch {
        try {
          rt.child.kill("SIGTERM");
        } catch {
          // Ignore
        }
      }
      setTimeout(() => {
        try {
          if (process.platform !== "win32") {
            process.kill(-pid, "SIGKILL");
          } else {
            rt.child.kill("SIGKILL");
          }
        } catch {
          // Process already exited
        }
      }, 400).unref();
    }
  }
}

function extractContentText(content: unknown): string {
  if (!content || typeof content !== "object") return "";
  const c = content as { type?: string; text?: string };
  if (typeof c.text === "string") return c.text;
  return "";
}

function buildPromptText(input: AcpTurnInput, systemPrompt?: string): string {
  const parts: string[] = [RUNTIME_INPUT_PROVENANCE_PROTOCOL];
  if (systemPrompt?.trim()) {
    parts.push(`SYSTEM_INSTRUCTIONS:\n${systemPrompt.trim()}`);
  }
  parts.push(
    `RUNTIME_TURN_ENVELOPE:\n\`\`\`json\n${JSON.stringify(input.envelope, null, 2)}\n\`\`\``
  );
  if (input.extraInstruction?.trim()) {
    parts.push(`ADDITIONAL_RUNTIME_NOTE:\n${input.extraInstruction.trim()}`);
  }
  return parts.join("\n\n");
}
