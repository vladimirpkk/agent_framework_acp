import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { Readable, Writable } from "node:stream";
import {
  client,
  ndJsonStream,
  PROTOCOL_VERSION,
  type ClientConnection,
  type McpServer,
} from "@agentclientprotocol/sdk";
import type { ObservabilityBus } from "./event-bus.js";
import { resolveStdioShimPath } from "./mcp-hub.js";
import { PermissionBroker } from "./permission-broker.js";
import {
  UNIVERSAL_PROVENANCE_PROTOCOL,
  type AcpBackend,
  type AcpExternalMcpServer,
  type AcpPastSessionSummary,
  type AcpPermissionOption,
  type AcpSessionHandle,
  type AcpTurnInput,
  type AcpTurnResult,
  type AcpWorkerConfig,
  type AcpWorkerStatus,
  type PermissionEvaluator,
  type SessionMcpEndpoint,
  type SessionSpec,
  type SessionSystemPrompt,
  type SystemPromptCapability,
} from "./types.js";

interface ActiveTurnRouting {
  traceId: string;
  sessionKey: string;
  session: SessionSpec;
  permissionEvaluator?: PermissionEvaluator;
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
  systemPromptCapability: SystemPromptCapability;
  loadedSessions: Set<string>;
  /** For workers without native systemPrompt support, inject once on first turn. */
  pendingFallbackPrompts: Map<string, string>;
  activeTurns: Map<string, ActiveTurnRouting>;
  stderrTail: string[];
  closed: boolean;
}

export interface AcpClientManagerOptions {
  workers: AcpWorkerConfig[];
  observability?: ObservabilityBus;
  permissionBroker?: PermissionBroker;
  stdioShimPath?: string;
  clientInfo?: { name: string; version: string };
}

/**
 * Pure scenario-agnostic ACP Client Manager powered by `@agentclientprotocol/sdk`.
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
      version: "0.2.0",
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
          systemPromptCapability: "prompt_fallback",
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
        systemPromptCapability: rt.systemPromptCapability,
        activeSessions: rt.loadedSessions.size,
      };
    });
  }

  async ensureSession(args: {
    session: SessionSpec;
    sessionUuid: string;
    mcpEndpoint: SessionMcpEndpoint;
    existingAcpSessionId?: string;
    extraMcpServers?: AcpExternalMcpServer[];
  }): Promise<AcpSessionHandle> {
    const workerId = args.session.agent;
    const rt = await this.ensureWorker(workerId);
    const cwd = args.session.cwd ?? rt.config.cwd ?? process.cwd();

    if (args.existingAcpSessionId && rt.loadedSessions.has(args.existingAcpSessionId)) {
      return {
        workerId,
        sessionKey: args.session.sessionKey,
        sessionUuid: args.sessionUuid,
        acpSessionId: args.existingAcpSessionId,
        resumed: false,
        rebuilt: false,
      };
    }

    const mcpServers = this.buildMcpServers(
      rt,
      args.mcpEndpoint,
      args.session,
      args.extraMcpServers
    );
    const resolvedPrompt = resolveSystemPrompt(rt.config.systemPrompt, args.session.systemPrompt);

    if (args.existingAcpSessionId && rt.loadSessionSupported) {
      try {
        const loadPayload = attachNativeSystemPrompt(
          {
            sessionId: args.existingAcpSessionId,
            cwd,
            mcpServers,
          },
          rt.systemPromptCapability,
          resolvedPrompt
        );
        const loadRes = (await this.requestWithAppendFallback(
          rt,
          "session/load",
          loadPayload,
          resolvedPrompt
        )) as { configOptions?: Array<{ id: string }> };
        rt.loadedSessions.add(args.existingAcpSessionId);
        await this.applyConfigOptions(rt, args.existingAcpSessionId, args.session, loadRes?.configOptions);
        return {
          workerId,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: args.existingAcpSessionId,
          resumed: true,
          rebuilt: false,
        };
      } catch {
        // Fall through cleanly to session/new with rebuilt=true
      }
    }

    const newPayload = attachNativeSystemPrompt(
      { cwd, mcpServers },
      rt.systemPromptCapability,
      resolvedPrompt
    );
    const created = (await this.requestWithAppendFallback(
      rt,
      "session/new",
      newPayload,
      resolvedPrompt
    )) as { sessionId: string; configOptions?: Array<{ id: string }> };

    rt.loadedSessions.add(created.sessionId);
    if (resolvedPrompt && rt.systemPromptCapability === "prompt_fallback") {
      rt.pendingFallbackPrompts.set(created.sessionId, resolvedPrompt.text);
    }
    await this.applyConfigOptions(rt, created.sessionId, args.session, created.configOptions);

    return {
      workerId,
      sessionKey: args.session.sessionKey,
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
      session: input.session,
      permissionEvaluator: input.permissionEvaluator,
      chunks: [],
    };
    rt.activeTurns.set(sessionId, routing);

    const fallbackSystemPrompt = rt.pendingFallbackPrompts.get(sessionId);
    if (fallbackSystemPrompt) {
      rt.pendingFallbackPrompts.delete(sessionId);
    }
    const promptText = buildPromptText(input, fallbackSystemPrompt);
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
      throw new Error(
        `Unknown ACP worker "${workerId}". Configured workers: [${[...this.configs.keys()].join(", ")}]`
      );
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
          const deny = options.find((o) => o.kind === "reject_once" || o.kind === "reject_always");
          return {
            outcome: deny
              ? { outcome: "selected" as const, optionId: deny.optionId }
              : { outcome: "cancelled" as const },
          };
        }

        return this.permissionBroker.handleRequest(
          {
            workerId: config.id,
            acpSessionId: sessionId,
            sessionKey: active.sessionKey,
            traceId: active.traceId,
            session: active.session,
            toolTitle: p?.toolCall?.title ?? p?.toolCall?.kind ?? "unknown_tool",
            toolKind: p?.toolCall?.kind,
            options,
          },
          active.permissionEvaluator
        );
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
        sessionCapabilities?: { list?: unknown; systemPrompt?: unknown };
        _meta?: {
          antigravity?: {
            systemPrompt?: { append?: boolean };
          };
        };
      };
    };

    const systemPromptCapability: SystemPromptCapability =
      init.agentCapabilities?.sessionCapabilities?.systemPrompt !== undefined
        ? "standard"
        : init.agentCapabilities?._meta?.antigravity?.systemPrompt?.append === true
          ? "antigravity_meta"
          : "prompt_fallback";

    const rt: WorkerRuntime = {
      config,
      child,
      connection,
      agentName: init.agentInfo?.name,
      agentVersion: init.agentInfo?.version,
      loadSessionSupported: Boolean(init.agentCapabilities?.loadSession),
      listSessionsSupported: Boolean(init.agentCapabilities?.sessionCapabilities?.list),
      httpMcpSupported: Boolean(init.agentCapabilities?.mcpCapabilities?.http),
      systemPromptCapability,
      loadedSessions: new Set(),
      pendingFallbackPrompts: new Map(),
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

  private async requestWithAppendFallback(
    rt: WorkerRuntime,
    method: "session/new" | "session/load",
    payload: Record<string, unknown>,
    resolvedPrompt: { text: string; mode: "append" | "override" } | null
  ): Promise<unknown> {
    try {
      return await rt.connection.agent.request(method, payload);
    } catch (err) {
      if (
        rt.systemPromptCapability === "standard" &&
        resolvedPrompt &&
        resolvedPrompt.mode === "override"
      ) {
        const retryPayload = {
          ...payload,
          systemPrompt: {
            mode: "append",
            content: [{ type: "text", text: resolvedPrompt.text }],
          },
        };
        return await rt.connection.agent.request(method, retryPayload);
      }
      throw err;
    }
  }

  private buildMcpServers(
    rt: WorkerRuntime,
    endpoint: SessionMcpEndpoint,
    session: SessionSpec,
    extraFromCaller?: AcpExternalMcpServer[]
  ): McpServer[] {
    const servers: McpServer[] = [];

    // Only mount SessionMcpHub when this session actually exposes >= 1 tool
    if (endpoint.tools.length > 0) {
      const pref = rt.config.mcpTransport ?? "auto";
      const useHttp = pref === "http" && rt.httpMcpSupported;
      if (useHttp) {
        servers.push({
          type: "http",
          name: "acp_session_hub",
          url: endpoint.url,
          headers: [{ name: "Authorization", value: `Bearer ${endpoint.token}` }],
        });
      } else {
        servers.push({
          name: "acp_session_hub",
          command: process.execPath,
          args: [this.stdioShimPath],
          env: [
            { name: "ACP_MCP_HUB_URL", value: endpoint.url },
            { name: "ACP_MCP_SESSION_TOKEN", value: endpoint.token },
          ],
        });
      }
    }

    const extras: AcpExternalMcpServer[] = [
      ...(rt.config.extraMcpServersProvider?.(session) ?? []),
      ...(extraFromCaller ?? []),
    ];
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
    session: SessionSpec,
    availableOptions?: Array<{ id: string }>
  ): Promise<void> {
    const availableIds = new Set((availableOptions ?? []).map((o) => o.id));
    const desiredMode = session.agentMode ?? rt.config.defaultMode;
    const desiredModel = session.model ?? rt.config.defaultModel;

    if (desiredMode && (availableIds.size === 0 || availableIds.has("mode"))) {
      try {
        await rt.connection.agent.request("session/set_config_option", {
          sessionId,
          configId: "mode",
          value: desiredMode,
        });
      } catch {
        // Best-effort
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
          // Already exited
        }
      }, 400).unref();
    }
  }
}

function resolveSystemPrompt(
  workerPrompt?: string,
  sessionPrompt?: SessionSystemPrompt
): { text: string; mode: "append" | "override" } | null {
  const parts: string[] = [];
  let mode: "append" | "override" = "append";
  if (workerPrompt?.trim()) parts.push(workerPrompt.trim());
  if (typeof sessionPrompt === "string") {
    if (sessionPrompt.trim()) parts.push(sessionPrompt.trim());
  } else if (sessionPrompt) {
    if (sessionPrompt.mode) mode = sessionPrompt.mode;
    if (sessionPrompt.text.trim()) parts.push(sessionPrompt.text.trim());
  }
  if (parts.length === 0) return null;
  return { text: parts.join("\n\n"), mode };
}

function attachNativeSystemPrompt(
  basePayload: Record<string, unknown>,
  capability: SystemPromptCapability,
  resolved: { text: string; mode: "append" | "override" } | null
): Record<string, unknown> {
  if (!resolved) return basePayload;
  if (capability === "standard") {
    return {
      ...basePayload,
      systemPrompt: {
        mode: resolved.mode,
        content: [{ type: "text", text: resolved.text }],
      },
    };
  }
  if (capability === "antigravity_meta") {
    return {
      ...basePayload,
      _meta: {
        antigravity: {
          systemPrompt: { append: resolved.text },
        },
      },
    };
  }
  return basePayload;
}

function extractContentText(content: unknown): string {
  if (!content || typeof content !== "object") return "";
  const c = content as { type?: string; text?: string };
  return typeof c.text === "string" ? c.text : "";
}

function buildPromptText(input: AcpTurnInput, systemPrompt?: string): string {
  const parts: string[] = [];
  if (typeof input.prompt === "string") {
    if (systemPrompt?.trim()) parts.push(`SYSTEM_INSTRUCTIONS:\n${systemPrompt.trim()}`);
    parts.push(input.prompt);
  } else {
    parts.push(UNIVERSAL_PROVENANCE_PROTOCOL);
    if (systemPrompt?.trim()) parts.push(`SYSTEM_INSTRUCTIONS:\n${systemPrompt.trim()}`);
    parts.push(
      `RUNTIME_TURN_ENVELOPE:\n\`\`\`json\n${JSON.stringify(input.prompt, null, 2)}\n\`\`\``
    );
  }
  if (input.extraInstruction?.trim()) {
    parts.push(`ADDITIONAL_RUNTIME_NOTE:\n${input.extraInstruction.trim()}`);
  }
  return parts.join("\n\n");
}
