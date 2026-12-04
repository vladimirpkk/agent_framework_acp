import { randomUUID } from "node:crypto";
import { AuditStore } from "./audit-store.js";
import { ObservabilityBus, type ActiveTurnView } from "./event-bus.js";
import { SessionMcpHub } from "./mcp-hub.js";
import { AbortError, MultiLaneSessionScheduler, type LaneMetrics } from "./scheduler.js";
import { KernelStore, type SessionRecord } from "./session-store.js";
import {
  sessionKeyToUuid,
  type AcpBackend,
  type AcpExternalMcpServer,
  type AcpPastSessionSummary,
  type AcpSessionHandle,
  type AcpTurnResult,
  type AcpWorkerStatus,
  type ContextContribution,
  type ContextProvider,
  type NormalizedAgentEvent,
  type PermissionEvaluator,
  type SessionSpec,
  type SessionTool,
  type TurnExecutionResult,
  type TurnInputEnvelope,
} from "./types.js";

export interface TurnHookContext {
  traceId: string;
  session: SessionSpec;
  sessionUuid: string;
  handle?: AcpSessionHandle;
  existingSession?: SessionRecord | null;
  signal: AbortSignal;
}

export interface TurnLifecycleHooks {
  /** Called right after acquiring the lane slot, before ensuring ACP session. Return proceed=false to abort cleanly. */
  beforeExecute?: (
    ctx: TurnHookContext
  ) => Promise<{ proceed: boolean; reason?: string }> | { proceed: boolean; reason?: string };
  /** Called right after ACP session is ensured & before prompt is sent (e.g. inject bootstrap context on fresh/rebuilt session). */
  buildPrompt?: (
    ctx: TurnHookContext & { handle: AcpSessionHandle }
  ) => Promise<string | TurnInputEnvelope> | string | TurnInputEnvelope;
  /** Called after ACP turn completes normally; return `{ retryInstruction }` to execute one bounded follow-up turn. */
  afterAcpTurn?: (
    ctx: TurnHookContext & { handle: AcpSessionHandle },
    result: AcpTurnResult
  ) => Promise<{ retryInstruction?: string } | void> | { retryInstruction?: string } | void;
  /** Always called in finally after unbinding MCP turn. */
  onFinally?: (ctx: TurnHookContext, result: TurnExecutionResult) => Promise<void> | void;
}

export interface RunTurnRequest {
  traceId?: string;
  session: SessionSpec;
  /** Either pass prompt directly or build dynamically inside `hooks.buildPrompt` once `rebuilt/resumed` is known. */
  prompt?: string | TurnInputEnvelope;
  tools?: SessionTool[];
  extraMcpServers?: AcpExternalMcpServer[];
  permissionEvaluator?: PermissionEvaluator;
  hooks?: TurnLifecycleHooks;
  /** Optional turn-scoped context providers appended to runtime-level contextProviders. */
  contextProviders?: ContextProvider[];
  /** Optional external AbortSignal (combined with runtime's own cancelTurn controller). */
  signal?: AbortSignal;
}

export interface SessionRuntimeOptions {
  acp: AcpBackend;
  store?: KernelStore;
  mcpHub?: SessionMcpHub;
  observability?: ObservabilityBus;
  /** Named concurrency lane limits, e.g. `{ interactive: 4, observe: 2, schedule: 2 }` or `{ default: 4 }`. */
  lanes?: Record<string, number>;
  defaultLaneLimit?: number;
  /** Optional generic Layer 1 context providers invoked before each ACP turn. */
  contextProviders?: ContextProvider[];
  onTurnFinished?: (result: TurnExecutionResult) => void;
}

export interface SessionRuntimeSnapshot {
  mcpHubPort: number;
  activeTurns: ActiveTurnView[];
  lanes: Record<string, LaneMetrics>;
  workers: AcpWorkerStatus[];
  persistedSessions: number;
}

interface RunningTurnState {
  traceId: string;
  sessionKey: string;
  session: SessionSpec;
  abortController: AbortController;
}

/**
 * Layer 1 Universal ACP Session Runtime Kernel.
 *
 * Completely scenario-agnostic: works identically for IM bots, Web chat apps,
 * GitHub PR review agents, DevOps alert triage, CLI multi-agent orchestration,
 * and scheduled automations.
 *
 * Core unit of execution: `(SessionSpec, Prompt, SessionTool[]) -> TurnExecutionResult`.
 */
export class SessionRuntime {
  readonly acp: AcpBackend;
  readonly store: KernelStore;
  readonly audit: AuditStore;
  readonly mcpHub: SessionMcpHub;
  readonly observability: ObservabilityBus;
  readonly scheduler: MultiLaneSessionScheduler;

  private readonly ownsStore: boolean;
  private startedMcpHub = false;
  private readonly runningTurns = new Map<string, RunningTurnState>();
  private readonly routeInfoByTrace = new Map<string, { strategy?: string; reason?: string }>();
  private readonly unsubscribeAudit: () => void;
  private started = false;

  constructor(private readonly opts: SessionRuntimeOptions) {
    this.acp = opts.acp;
    this.ownsStore = !opts.store;
    this.store = opts.store ?? new KernelStore(":memory:");
    this.audit = new AuditStore(this.store.getDatabase());
    this.mcpHub = opts.mcpHub ?? new SessionMcpHub();
    this.observability = opts.observability ?? new ObservabilityBus();
    this.scheduler = new MultiLaneSessionScheduler(opts.lanes, opts.defaultLaneLimit);

    this.mcpHub.setInvocationObserver((ev) => {
      const resultText = ev.result.content.map((c) => c.text ?? "").join("\n");
      this.audit.recordTurnEvent({
        traceId: ev.traceId,
        sessionKey: ev.sessionKey,
        tsMs: ev.tsMs,
        kind: "mcp_tool_call",
        title: ev.toolName,
        durationMs: ev.durationMs,
        isError: ev.isError,
        payload: {
          agent: ev.agent,
          arguments: ev.arguments,
          resultText,
        },
      });
    });

    this.unsubscribeAudit = this.observability.subscribe((ev) => {
      this.persistObservabilityEvent(ev);
    });
  }

  private persistObservabilityEvent(ev: NormalizedAgentEvent): void {
    try {
      if (ev.kind === "route_selected") {
        this.routeInfoByTrace.set(ev.traceId, { strategy: ev.strategy, reason: ev.reason });
        this.audit.recordTurnEvent({
          traceId: ev.traceId,
          sessionKey: ev.sessionKey,
          tsMs: ev.ts,
          kind: "route_selected",
          title: `${ev.agent} (${ev.strategy})`,
          payload: { agent: ev.agent, strategy: ev.strategy, candidates: ev.candidates, reason: ev.reason },
        });
        return;
      }
      if (ev.kind === "delegation_started" || ev.kind === "delegation_completed") {
        this.audit.recordTurnEvent({
          traceId: ev.traceId,
          sessionKey: ev.sessionKey,
          tsMs: ev.ts,
          kind: ev.kind,
          title: `${ev.agent} -> ${ev.targetAgent}`,
          durationMs: ev.kind === "delegation_completed" ? ev.durationMs : undefined,
          isError: ev.kind === "delegation_completed" && ev.status !== "completed",
          payload:
            ev.kind === "delegation_started"
              ? { targetAgent: ev.targetAgent, childSessionKey: ev.childSessionKey, taskPreview: ev.taskPreview }
              : { targetAgent: ev.targetAgent, childSessionKey: ev.childSessionKey, status: ev.status },
        });
        return;
      }
      if (ev.kind === "permission_requested") {
        this.audit.recordTurnEvent({
          traceId: ev.traceId,
          sessionKey: ev.sessionKey,
          tsMs: ev.ts,
          kind: "permission_requested",
          title: ev.title,
          isError: ev.decision === "auto_deny",
          payload: { requestId: ev.requestId, decision: ev.decision, agent: ev.agent },
        });
        this.audit.recordAction({
          tsMs: ev.ts,
          traceId: ev.traceId,
          sessionKey: ev.sessionKey,
          category: "permission",
          action: `permission.${ev.decision}`,
          actorId: ev.agent,
          target: ev.title,
          outcome: ev.decision === "auto_deny" ? "denied" : ev.decision === "ask_approver" ? "pending" : "ok",
          summary: `${ev.title} -> ${ev.decision}`,
          details: { requestId: ev.requestId, decision: ev.decision },
        });
        return;
      }
      if (ev.kind === "escalation_requested" || ev.kind === "escalation_resolved") {
        this.audit.recordTurnEvent({
          traceId: ev.traceId,
          sessionKey: ev.sessionKey,
          tsMs: ev.ts,
          kind: ev.kind,
          title: ev.kind === "escalation_requested" ? ev.question : `escalation:${ev.escalationId}`,
          isError: ev.kind === "escalation_resolved" && !ev.answered,
          payload: ev as unknown as Record<string, unknown>,
        });
        if (ev.kind === "escalation_resolved") {
          this.audit.recordAction({
            tsMs: ev.ts,
            traceId: ev.traceId,
            sessionKey: ev.sessionKey,
            category: "escalation",
            action: ev.answered ? "escalation.answered" : "escalation.timeout",
            target: ev.escalationId,
            outcome: ev.answered ? "ok" : "error",
            summary: ev.answered ? "Owner answered ask_human escalation" : "ask_human escalation timed out",
            details: { escalationId: ev.escalationId, answered: ev.answered, timedOut: ev.timedOut },
          });
        }
        return;
      }
      if (ev.kind === "tool_start") {
        this.audit.recordTurnEvent({
          traceId: ev.traceId,
          sessionKey: ev.sessionKey,
          tsMs: ev.ts,
          kind: "tool_call",
          title: ev.title,
          payload: { toolCallId: ev.toolCallId, toolKind: ev.toolKind, agent: ev.agent },
        });
      }
    } catch {
      // Never throw from observability audit hook
    }
  }

  async start(): Promise<void> {
    if (this.started) return;
    this.started = true;
    if (this.mcpHub.getPort() === 0) {
      await this.mcpHub.start();
      this.startedMcpHub = true;
    }
  }

  async stop(): Promise<void> {
    if (!this.started) return;
    this.started = false;
    for (const entry of this.runningTurns.values()) {
      entry.abortController.abort();
    }
    this.runningTurns.clear();
    await this.acp.shutdown();
    if (this.startedMcpHub) {
      await this.mcpHub.stop();
      this.startedMcpHub = false;
    }
    if (this.ownsStore) {
      this.unsubscribeAudit();
      this.store.close();
    }
  }

  /**
   * Executes one serialized turn inside the target `SessionSpec`:
   * 1. Enqueues onto `(session.lane, session.sessionKey)` (strict per-session FIFO).
   * 2. Runs optional `hooks.beforeExecute` gate.
   * 3. Registers session tools on loopback `SessionMcpHub`.
   * 4. Calls `acp.ensureSession` (automatically resuming via `session/load` or falling back cleanly).
   * 5. Persists `acpSessionId` in `KernelStore`.
   * 6. Binds active turn to `SessionMcpHub`, runs ACP prompt (+ optional bounded retry hook).
   * 7. Emits normalized lifecycle events on `ObservabilityBus` and cleans up reliably.
   */
  async runTurn(req: RunTurnRequest): Promise<TurnExecutionResult> {
    if (!this.started) {
      await this.start();
    }

    const startedAtMs = Date.now();
    const traceId = req.traceId ?? `tr_${randomUUID().slice(0, 12)}`;
    const session = req.session;
    const lane = session.lane ?? "default";
    const sessionUuid = sessionKeyToUuid(session.sessionKey);

    const ac = new AbortController();
    const onExternalAbort = () => ac.abort();
    if (req.signal?.aborted) {
      ac.abort();
    } else {
      req.signal?.addEventListener("abort", onExternalAbort, { once: true });
    }

    const runningState: RunningTurnState = {
      traceId,
      sessionKey: session.sessionKey,
      session,
      abortController: ac,
    };
    this.runningTurns.set(traceId, runningState);

    this.observability.emit({
      kind: "turn_lifecycle",
      traceId,
      sessionKey: session.sessionKey,
      agent: session.agent,
      phase: "queued",
      detail: { lane, metadata: session.metadata },
      ts: startedAtMs,
    });

    const hookCtx: TurnHookContext = {
      traceId,
      session,
      sessionUuid,
      signal: ac.signal,
    };

    let acpSessionId: string | undefined;
    let resumed = false;
    let rebuilt = false;
    let stopReason: string | undefined;
    let assistantText = "";
    let inputText = "";
    let status: TurnExecutionResult["status"] = "completed";
    let errorMessage: string | undefined;
    let abortReason: string | undefined;

    this.audit.upsertTurn({
      traceId,
      sessionKey: session.sessionKey,
      sessionUuid,
      workerId: session.agent,
      lane,
      status: "running",
      inputText: "",
      assistantText: "",
      startedAtMs,
      endedAtMs: startedAtMs,
      durationMs: 0,
      toolCallCount: 0,
      failedToolCount: 0,
      metadata: session.metadata ?? {},
    });

    try {
      await this.scheduler.run(
        lane,
        session.sessionKey,
        async (signal) => {
          if (req.hooks?.beforeExecute) {
            const gate = await req.hooks.beforeExecute(hookCtx);
            if (!gate.proceed) {
              status = "aborted_pre_run";
              abortReason = gate.reason;
              return;
            }
          }

          this.observability.registerActiveTurn({
            traceId,
            sessionKey: session.sessionKey,
            agent: session.agent,
            lane,
            startedAtMs: Date.now(),
            metadata: session.metadata,
          });
          this.observability.emit({
            kind: "turn_lifecycle",
            traceId,
            sessionKey: session.sessionKey,
            agent: session.agent,
            phase: "started",
            ts: Date.now(),
          });

          const mcpEndpoint = this.mcpHub.registerSession({
            sessionUuid,
            tools: req.tools ?? [],
          });

          const existing = this.store.getSession(session.sessionKey);
          hookCtx.existingSession = existing;

          const handle = await this.acp.ensureSession({
            session,
            sessionUuid,
            mcpEndpoint,
            existingAcpSessionId: existing?.acpSessionId,
            extraMcpServers: req.extraMcpServers,
          });
          hookCtx.handle = handle;
          acpSessionId = handle.acpSessionId;
          resumed = handle.resumed;
          rebuilt = handle.rebuilt;

          this.store.upsertSession({
            sessionKey: session.sessionKey,
            sessionUuid,
            agent: session.agent,
            acpSessionId: handle.acpSessionId,
            revision: session.revision,
            metadata: session.metadata ?? existing?.metadata ?? {},
            updatedAtMs: Date.now(),
          });

          this.mcpHub.bindTurn(sessionUuid, {
            traceId,
            sessionKey: session.sessionKey,
            sessionUuid,
            agent: session.agent,
            metadata: session.metadata,
            signal,
          });

          let prompt = req.hooks?.buildPrompt
            ? await req.hooks.buildPrompt({ ...hookCtx, handle })
            : req.prompt;
          if (!prompt) {
            throw new Error("SessionRuntime.runTurn requires either `prompt` or `hooks.buildPrompt`");
          }

          const providers = [
            ...(this.opts.contextProviders ?? []),
            ...(req.contextProviders ?? []),
          ];
          if (providers.length > 0) {
            prompt = await this.applyContextProviders({
              providers,
              traceId,
              session,
              sessionUuid,
              prompt,
              rebuilt,
              resumed,
              signal,
            });
          }

          inputText = extractAuditInputText(prompt);
          this.audit.upsertTurn({
            traceId,
            sessionKey: session.sessionKey,
            sessionUuid,
            workerId: session.agent,
            lane,
            status: "running",
            inputText,
            assistantText: "",
            startedAtMs,
            endedAtMs: Date.now(),
            durationMs: Date.now() - startedAtMs,
            toolCallCount: 0,
            failedToolCount: 0,
            metadata: session.metadata ?? {},
          });

          const firstRes = await this.acp.runTurn(
            {
              traceId,
              handle,
              session,
              prompt,
              permissionEvaluator: req.permissionEvaluator,
            },
            signal
          );
          stopReason = firstRes.stopReason;
          assistantText = firstRes.assistantText;

          if (firstRes.cancelled || signal.aborted) {
            status = "cancelled";
            return;
          }

          if (req.hooks?.afterAcpTurn) {
            const follow = await req.hooks.afterAcpTurn({ ...hookCtx, handle }, firstRes);
            if (follow?.retryInstruction && !signal.aborted) {
              const retryRes = await this.acp.runTurn(
                {
                  traceId,
                  handle,
                  session,
                  prompt,
                  extraInstruction: follow.retryInstruction,
                  permissionEvaluator: req.permissionEvaluator,
                },
                signal
              );
              stopReason = retryRes.stopReason;
              if (retryRes.assistantText) {
                assistantText = assistantText
                  ? `${assistantText}\n${retryRes.assistantText}`
                  : retryRes.assistantText;
              }
              if (retryRes.cancelled || signal.aborted) {
                status = "cancelled";
              }
            }
          }
        },
        ac.signal
      );
    } catch (err) {
      if (err instanceof AbortError || ac.signal.aborted) {
        status = "cancelled";
      } else {
        status = "failed";
        errorMessage = err instanceof Error ? err.message : String(err);
      }
    } finally {
      req.signal?.removeEventListener("abort", onExternalAbort);
      this.mcpHub.unbindTurn(sessionUuid, traceId);
      this.runningTurns.delete(traceId);
    }

    const finalStatus = status as TurnExecutionResult["status"];
    const result: TurnExecutionResult = {
      traceId,
      sessionKey: session.sessionKey,
      sessionUuid,
      agent: session.agent,
      acpSessionId,
      resumed,
      rebuilt,
      status: finalStatus,
      stopReason,
      assistantText,
      durationMs: Date.now() - startedAtMs,
      error: errorMessage,
      abortReason,
    };

    try {
      await req.hooks?.onFinally?.(hookCtx, result);
    } catch {
      // Never let cleanup hook crash result delivery
    }

    const endedAtMs = Date.now();
    const routeInfo = this.routeInfoByTrace.get(traceId);
    this.routeInfoByTrace.delete(traceId);
    try {
      this.audit.upsertTurn({
        traceId,
        sessionKey: session.sessionKey,
        sessionUuid,
        workerId: session.agent,
        lane,
        status: finalStatus,
        inputText,
        assistantText,
        routeStrategy: routeInfo?.strategy,
        routeReason: routeInfo?.reason,
        error: errorMessage ?? abortReason,
        startedAtMs,
        endedAtMs,
        durationMs: endedAtMs - startedAtMs,
        toolCallCount: 0,
        failedToolCount: 0,
        metadata: {
          ...(session.metadata ?? {}),
          acpSessionId,
          resumed,
          rebuilt,
          stopReason,
        },
      });
    } catch {
      // Never break turn completion if audit store write fails
    }

    this.observability.emit({
      kind: "turn_lifecycle",
      traceId,
      sessionKey: session.sessionKey,
      agent: session.agent,
      phase:
        finalStatus === "cancelled" || finalStatus === "aborted_pre_run"
          ? "cancelled"
          : finalStatus === "failed"
            ? "failed"
            : "completed",
      detail: { status: finalStatus, stopReason, resumed, rebuilt, abortReason },
      ts: Date.now(),
    });
    this.observability.completeActiveTurn(traceId, result);
    this.opts.onTurnFinished?.(result);
    return result;
  }

  cancelTurn(traceIdOrSessionKey: string): boolean {
    let cancelled = false;
    for (const entry of this.runningTurns.values()) {
      if (entry.traceId === traceIdOrSessionKey || entry.sessionKey === traceIdOrSessionKey) {
        entry.abortController.abort();
        cancelled = true;
      }
    }
    return cancelled;
  }

  cancelWhere(predicate: (state: { traceId: string; sessionKey: string; session: SessionSpec }) => boolean): number {
    let count = 0;
    for (const entry of this.runningTurns.values()) {
      if (predicate(entry)) {
        entry.abortController.abort();
        count += 1;
      }
    }
    return count;
  }

  async listPastSessions(workerId: string, cwd?: string): Promise<AcpPastSessionSummary[]> {
    return (await this.acp.listPastSessions?.(workerId, cwd)) ?? [];
  }

  /**
   * Universal past-session activation: binds any existing ACP sessionId onto `sessionKey`
   * so the next `runTurn()` resumes it seamlessly via ACP `session/load`.
   */
  attachPastSession(args: {
    sessionKey: string;
    agent: string;
    acpSessionId: string;
    revision?: string;
    metadata?: Record<string, unknown>;
  }): SessionRecord {
    const sessionUuid = sessionKeyToUuid(args.sessionKey);
    const record: SessionRecord = {
      sessionKey: args.sessionKey,
      sessionUuid,
      agent: args.agent,
      acpSessionId: args.acpSessionId,
      revision: args.revision,
      metadata: args.metadata ?? {},
      updatedAtMs: Date.now(),
    };
    this.store.upsertSession(record);
    return record;
  }

  listSessions(limit = 50): SessionRecord[] {
    return this.store.listSessions(limit);
  }

  getSnapshot(): SessionRuntimeSnapshot {
    return {
      mcpHubPort: this.mcpHub.getPort(),
      activeTurns: this.observability.listActiveTurns(),
      lanes: this.scheduler.getMetrics(),
      workers: this.acp.getWorkerStatuses?.() ?? [],
      persistedSessions: this.store.listSessions(500).length,
    };
  }

  private async applyContextProviders(args: {
    providers: ContextProvider[];
    traceId: string;
    session: SessionSpec;
    sessionUuid: string;
    prompt: string | TurnInputEnvelope;
    rebuilt: boolean;
    resumed: boolean;
    signal: AbortSignal;
  }): Promise<string | TurnInputEnvelope> {
    let currentPrompt = args.prompt;
    const contributions: ContextContribution[] = [];

    for (const provider of args.providers) {
      const started = Date.now();
      try {
        const contribution = await provider.buildContext({
          traceId: args.traceId,
          session: args.session,
          sessionUuid: args.sessionUuid,
          prompt: currentPrompt,
          rebuilt: args.rebuilt,
          resumed: args.resumed,
          signal: args.signal,
        });
        if (!contribution) continue;
        contributions.push(contribution);

        if (contribution.retrievalFunnel) {
          const funnelId = this.audit.recordRetrieval({
            ...contribution.retrievalFunnel,
            traceId: contribution.retrievalFunnel.traceId ?? args.traceId,
            sessionKey: contribution.retrievalFunnel.sessionKey ?? args.session.sessionKey,
            provider: contribution.retrievalFunnel.provider ?? contribution.provider ?? provider.name,
          });
          this.audit.recordTurnEvent({
            traceId: args.traceId,
            sessionKey: args.session.sessionKey,
            kind: "context_retrieval",
            title: `${contribution.provider} (${contribution.retrievalFunnel.mode})`,
            durationMs: contribution.retrievalFunnel.durationMs ?? Date.now() - started,
            payload: {
              retrievalId: funnelId,
              mode: contribution.retrievalFunnel.mode,
              candidateCount: contribution.retrievalFunnel.candidateCount,
              selectedCount: contribution.retrievalFunnel.selectedIds.length,
              fallbackUsed: contribution.retrievalFunnel.fallbackUsed,
            },
          });
        }
      } catch (err) {
        this.audit.recordTurnEvent({
          traceId: args.traceId,
          sessionKey: args.session.sessionKey,
          kind: "context_provider_error",
          title: provider.name,
          durationMs: Date.now() - started,
          isError: true,
          payload: { error: err instanceof Error ? err.message : String(err) },
        });
      }
    }

    if (contributions.length === 0) return currentPrompt;

    if (typeof currentPrompt === "string") {
      const blocks = contributions
        .filter((c) => c.text && c.text.trim())
        .map((c) => `[Context: ${c.provider}]\n${c.text!.trim()}`);
      if (blocks.length === 0) return currentPrompt;
      return `${blocks.join("\n\n")}\n\n${currentPrompt}`;
    }

    const extraItems = contributions
      .filter((c) => c.text && c.text.trim())
      .map((c, idx) => ({
        id: `ctx_${args.traceId}_${idx}`,
        producer: "system" as const,
        integrity: "trusted" as const,
        relation: `context_provider:${c.provider}`,
        instructionScope: "context_only" as const,
        timestampMs: Date.now(),
        text: c.text!.trim(),
        metadata: c.metadata,
      }));

    const mergedMeta: Record<string, unknown> = { ...(currentPrompt.context ?? {}) };
    for (const c of contributions) {
      if (c.metadata) {
        mergedMeta[`context_${c.provider}`] = c.metadata;
      }
    }

    return {
      ...currentPrompt,
      context: mergedMeta,
      items: [...extraItems, ...currentPrompt.items],
    };
  }
}

function extractAuditInputText(prompt: string | TurnInputEnvelope): string {
  if (typeof prompt === "string") return prompt;
  const actionable = prompt.items.filter(
    (it) => it.relation === "current_message" || it.relation === "observation_batch_item"
  );
  const src = actionable.length > 0 ? actionable : prompt.items.slice(-3);
  return src
    .map((it) => {
      const who = it.actor?.displayName || it.actor?.id || "";
      return who ? `${who}: ${it.text}` : it.text;
    })
    .join("\n");
}
