import { randomUUID } from "node:crypto";
import type { AcpBackend, AcpPastSessionSummary, AcpWorkerStatus } from "../acp/types.js";
import type { PermissionBroker } from "../acp/permission-broker.js";
import { ObservabilityBus, type ActiveTurnView } from "../admin/event-bus.js";
import type { ChannelGatewayPort, OutboundMessage, OwnerNotifyPort } from "../channel/types.js";
import { buildRuntimeTurnEnvelope, type RuntimeTurnEnvelope } from "../core/provenance.js";
import { buildSessionKey, sessionKeyToUuid } from "../core/session-key.js";
import type {
  ControlActionEvent,
  GatewayEvent,
  InboundMessageEvent,
  OwnerActivityEvent,
  PersonalPrincipal,
  TurnGrant,
  TurnSummary,
} from "../core/types.js";
import {
  SessionMcpHub,
  type SessionExtraTool,
} from "../mcp/session-mcp-hub.js";
import {
  DualTrackCoalescer,
  type CoalescedBatch,
  type CoalescerConfig,
} from "../pipeline/coalescer.js";
import {
  DeliveryFuseError,
  TurnAcknowledgement,
  TurnOutputController,
} from "../pipeline/delivery.js";
import {
  AbortError,
  MultiLaneSessionScheduler,
  type LaneConcurrencyConfig,
  type LaneMetrics,
} from "../pipeline/scheduler.js";
import { PolicyEngine, type PolicyConfig, type PolicyEvalContext } from "../policy/engine.js";
import {
  RuntimeStore,
  type DraftOutboxRow,
  type DraftStatus,
  type ScheduleJobRow,
  type SessionThreadRow,
} from "../store/runtime-store.js";

export interface OrchestratorOptions {
  gateway: ChannelGatewayPort;
  acp: AcpBackend;
  policy: PolicyEngine;
  store: RuntimeStore;
  ownerNotify?: OwnerNotifyPort;
  permissionBroker?: PermissionBroker;
  observability?: ObservabilityBus;
  mcpHub?: SessionMcpHub;
  schedulerConfig?: Partial<LaneConcurrencyConfig>;
  coalescerConfig?: CoalescerConfig;
  /** Default reaction emoji for interactive TurnAcknowledgement. Default "THINKING". */
  ackReactionEmoji?: string;
  /** Hard DeliveryFuse timeout in ms. Default 60000ms. */
  deliveryFuseMs?: number;
  /** Max direct messages allowed per turn. Default 4. */
  maxDirectMessagesPerTurn?: number;
  /** Dedupe TTL in ms. Default 10 minutes. */
  dedupeTtlMs?: number;
  /** Draft approval TTL in ms. Default 24 hours. */
  draftTtlMs?: number;
  /** Fallback text sent ONLY in non-stealth interactive turns with 0 confirmed sends. */
  fallbackReplyText?: string;
  /** Enable automatic schedule polling timer on start(). Default 0 (disabled unless positive). */
  schedulePollIntervalMs?: number;
  /** Lease duration for claimed schedule jobs in ms. Default 60000ms. */
  scheduleLeaseMs?: number;
  /** Optional host hook to persist record_state MCP tool writes. */
  onRecordState?: (args: {
    traceId: string;
    chatId: string;
    anchor: string;
    key: string;
    value: Record<string, unknown>;
    summary?: string;
  }) => Promise<{ ok: boolean; error?: string }>;
  /** Optional host hook to attach scenario-specific MCP tools (e.g. memory, browser-sidecar). */
  extraToolsProvider?: (grant: TurnGrant) => SessionExtraTool[];
  /** Optional callback fired whenever a turn settles (handy for testing & metrics). */
  onTurnSettled?: (summary: TurnSummary) => void;
}

interface RunningTurnEntry {
  traceId: string;
  sessionKey: string;
  accountId: string;
  chatId: string;
  anchor: string;
  executionMode: TurnGrant["executionMode"];
  abortController: AbortController;
  ownerYielded: boolean;
}

export interface RuntimeSnapshot {
  policyRevision: string;
  mcpHubPort: number;
  activeTurns: ActiveTurnView[];
  lanes: Record<"interactive" | "observe" | "schedule", LaneMetrics>;
  coalescer: { interactiveBuckets: number; observationBuckets: number };
  workers: AcpWorkerStatus[];
  pendingDrafts: number;
}

/**
 * Top-level scenario-agnostic Personal Proxy Agent Orchestrator.
 * Connects Gateway -> PolicyEngine -> DualTrackCoalescer -> MultiLaneSessionScheduler ->
 * SessionMcpHub -> AcpBackend -> TurnOutputController / DraftOutbox / OwnerNotifyPort.
 */
export class PersonalAgentOrchestrator {
  readonly observability: ObservabilityBus;
  readonly mcpHub: SessionMcpHub;
  readonly scheduler: MultiLaneSessionScheduler;
  readonly coalescer: DualTrackCoalescer;

  private readonly instanceId = `orch_${randomUUID().slice(0, 8)}`;
  private readonly runningTurns = new Map<string, RunningTurnEntry>();
  private readonly dedupeKeysByEvent = new WeakMap<InboundMessageEvent, string>();
  private startedMcpHub = false;
  private scheduleTimer?: ReturnType<typeof setInterval>;
  private started = false;

  constructor(private readonly opts: OrchestratorOptions) {
    this.observability = opts.observability ?? new ObservabilityBus();
    this.mcpHub = opts.mcpHub ?? new SessionMcpHub();
    this.scheduler = new MultiLaneSessionScheduler(opts.schedulerConfig);
    this.coalescer = new DualTrackCoalescer(
      {
        onDispatch: async (batch) => {
          await this.executeCoalescedBatch(batch);
        },
        onDeferred: async (batch, delayMs, reason) => {
          this.opts.store.createJob({
            kind: "deferred_observe",
            sourceChatId: batch.chatId,
            sourceAnchor: batch.anchor,
            agent: batch.grant.agent,
            payload: {
              accountId: batch.principal.accountId,
              reason,
              events: batch.events,
            },
            runAtMs: Date.now() + Math.max(100, delayMs),
          });
        },
      },
      opts.coalescerConfig
    );
  }

  async start(): Promise<void> {
    if (this.started) return;
    this.started = true;
    if (this.mcpHub.getPort() === 0) {
      await this.mcpHub.start();
      this.startedMcpHub = true;
    }
    await this.opts.gateway.start((event) => this.handleGatewayEvent(event));

    const pollMs = this.opts.schedulePollIntervalMs ?? 0;
    if (pollMs > 0) {
      this.scheduleTimer = setInterval(() => {
        void this.runDueSchedulesOnce();
      }, pollMs);
      this.scheduleTimer.unref();
    }
  }

  async stop(): Promise<void> {
    if (!this.started) return;
    this.started = false;
    if (this.scheduleTimer) {
      clearInterval(this.scheduleTimer);
      this.scheduleTimer = undefined;
    }
    this.coalescer.stop();
    for (const entry of this.runningTurns.values()) {
      entry.abortController.abort();
    }
    this.runningTurns.clear();
    await this.opts.gateway.stop();
    await this.opts.acp.shutdown();
    if (this.startedMcpHub) {
      await this.mcpHub.stop();
      this.startedMcpHub = false;
    }
  }

  /**
   * Main ingress dispatcher for all normalized GatewayEvent objects.
   */
  async handleGatewayEvent(event: GatewayEvent): Promise<void> {
    try {
      if (event.type === "owner.activity") {
        await this.handleOwnerYield(event.accountId, event.chatId, event.anchor);
        return;
      }

      if (event.type === "control.action") {
        await this.handleControlAction(event);
        return;
      }

      await this.handleInboundMessage(event);
    } finally {
      if (this.opts.gateway.ackEvent) {
        await this.opts.gateway.ackEvent(event.seq).catch(() => undefined);
      }
    }
  }

  /**
   * OwnerYield: owner manually replied in a chat/thread.
   * 1. Cancels any pending observation buffer for this (chatId, anchor).
   * 2. Aborts any in-flight observation turn (triggering ACP `session/cancel`).
   * 3. Atomically supersedes all pending drafts & updates OwnerBot cards.
   */
  async handleOwnerYield(accountId: string, chatId: string, anchor: string): Promise<{
    cancelledBufferedEvents: number;
    abortedTurns: number;
    supersededDrafts: number;
  }> {
    const cancelledBufferedEvents = this.coalescer.cancelObservation(accountId, chatId, anchor);

    let abortedTurns = 0;
    for (const entry of this.runningTurns.values()) {
      if (
        entry.executionMode === "observation" &&
        entry.accountId === accountId &&
        entry.chatId === chatId &&
        entry.anchor === anchor
      ) {
        entry.ownerYielded = true;
        entry.abortController.abort();
        abortedTurns += 1;
      }
    }

    const superseded = this.opts.store.supersedePendingDraftsByOwner(chatId, anchor);
    for (const d of superseded) {
      if (d.ownerCardMsgId) {
        await this.opts.ownerNotify?.updateCard?.(
          d.ownerCardMsgId,
          "✋ 主人已亲自回复，草稿已自动作废"
        );
      }
    }

    return {
      cancelledBufferedEvents,
      abortedTurns,
      supersededDrafts: superseded.length,
    };
  }

  /**
   * Executes all due jobs from `deferred_schedules` once (with live re-auth + lease heartbeat).
   */
  async runDueSchedulesOnce(nowMs = Date.now()): Promise<number> {
    const leaseMs = this.opts.scheduleLeaseMs ?? 60_000;
    const dueJobs = this.opts.store.claimDueJobs(this.instanceId, leaseMs, 5, nowMs);
    let processed = 0;

    for (const job of dueJobs) {
      processed += 1;
      await this.executeScheduleJob(job, leaseMs);
    }
    return processed;
  }

  // -------------------- Admin / Console APIs --------------------

  getRuntimeSnapshot(): RuntimeSnapshot {
    return {
      policyRevision: this.opts.policy.getPolicyRevision(),
      mcpHubPort: this.mcpHub.getPort(),
      activeTurns: this.observability.listActiveTurns(),
      lanes: this.scheduler.getMetrics(),
      coalescer: this.coalescer.getPendingStats(),
      workers: this.opts.acp.getWorkerStatuses?.() ?? [],
      pendingDrafts: this.opts.store.listDrafts("pending", 500).length,
    };
  }

  updatePolicy(nextConfig: PolicyConfig): string {
    return this.opts.policy.updateConfig(nextConfig);
  }

  simulatePolicy(event: InboundMessageEvent, ctx: PolicyEvalContext) {
    return this.opts.policy.simulate(event, ctx);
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

  async listPastSessions(workerId: string, cwd?: string): Promise<AcpPastSessionSummary[]> {
    return (await this.opts.acp.listPastSessions?.(workerId, cwd)) ?? [];
  }

  /**
   * Owner-only past session activation: binds an existing ACP sessionId onto a target
   * chat sessionKey so the next turn seamlessly resumes it via ACP `session/load`.
   */
  attachPastSession(args: {
    accountId: string;
    chatId: string;
    anchor: string;
    mode: TurnGrant["executionMode"];
    profile: string;
    agent: string;
    acpSessionId: string;
  }): { sessionKey: string; sessionUuid: string } {
    const policyRevision = this.opts.policy.getPolicyRevision();
    const sessionKey = buildSessionKey({
      accountId: args.accountId,
      chatId: args.chatId,
      anchor: args.anchor,
      mode: args.mode,
      profile: args.profile,
      agent: args.agent,
      policyRevision,
    });
    const sessionUuid = sessionKeyToUuid(sessionKey);
    this.opts.store.attachPastSession({
      sessionKey,
      sessionUuid,
      accountId: args.accountId,
      chatId: args.chatId,
      anchor: args.anchor,
      agent: args.agent,
      acpSessionId: args.acpSessionId,
      policyRevision,
    });
    return { sessionKey, sessionUuid };
  }

  listDrafts(status?: DraftStatus, limit = 50): DraftOutboxRow[] {
    return this.opts.store.listDrafts(status, limit);
  }

  listThreads(limit = 50): SessionThreadRow[] {
    return this.opts.store.listThreads(limit);
  }

  // -------------------- Internal Flow --------------------

  private async handleInboundMessage(event: InboundMessageEvent): Promise<void> {
    if (event.flags.isGatewayEcho) {
      return;
    }

    // Owner manually speaking in a non-self chat without an explicit command triggers OwnerYield
    if (event.sender.isSelfAccount && !event.conversation.isSelfChat) {
      const cmd = this.opts.policy.extractMatchingCommand(event.message.content);
      if (!cmd) {
        await this.handleOwnerYield(event.accountId, event.message.chatId, event.message.anchor);
        return;
      }
    }

    const topicPresence = this.opts.store.hasTopicPresence(
      event.accountId,
      event.message.chatId,
      event.message.anchor
    );
    const { principal, grant } = this.opts.policy.evaluate(event, { topicPresence });

    if (grant.verdict !== "allow") {
      return;
    }

    const sessionKey = buildSessionKey({
      accountId: event.accountId,
      chatId: event.message.chatId,
      anchor: event.message.anchor,
      mode: grant.executionMode,
      profile: grant.profile,
      agent: grant.agent,
      policyRevision: grant.policyRevision,
    });

    const dedupeKey = `${event.accountId}:${event.message.chatId}:${event.message.msgId}`;
    const dedupeTtlMs = this.opts.dedupeTtlMs ?? 10 * 60 * 1000;
    const claimed = this.opts.store.claimInput(dedupeKey, sessionKey, dedupeTtlMs, event.eventTimeMs);
    if (!claimed) {
      return;
    }
    this.dedupeKeysByEvent.set(event, dedupeKey);

    this.coalescer.enqueue(event, principal, grant);
  }

  private async handleControlAction(event: ControlActionEvent): Promise<void> {
    const payload = event.payload;

    if (event.action === "turn.break") {
      const target =
        typeof payload.traceId === "string"
          ? payload.traceId
          : typeof payload.sessionKey === "string"
            ? payload.sessionKey
            : "";
      if (target) this.cancelTurn(target);
      return;
    }

    if (event.action === "permission.respond") {
      const requestId = typeof payload.requestId === "string" ? payload.requestId : "";
      const optionId =
        typeof payload.optionId === "string"
          ? payload.optionId
          : typeof payload.decision === "string"
            ? payload.decision
            : "";
      if (requestId && optionId) {
        this.opts.permissionBroker?.resolveApproval(requestId, optionId);
      }
      return;
    }

    if (event.action === "draft.reject") {
      const draftId = typeof payload.draftId === "string" ? payload.draftId : "";
      if (!draftId) return;
      const draft = this.opts.store.getDraft(draftId);
      const changed = this.opts.store.rejectDraft(draftId);
      if (changed && draft?.ownerCardMsgId) {
        await this.opts.ownerNotify?.updateCard?.(draft.ownerCardMsgId, "🗑️ 草稿已丢弃");
      }
      return;
    }

    if (event.action === "draft.approve" || event.action === "draft.edit_and_send") {
      const draftId = typeof payload.draftId === "string" ? payload.draftId : "";
      if (!draftId) return;
      const editedText =
        event.action === "draft.edit_and_send" && typeof payload.text === "string"
          ? payload.text
          : undefined;

      // Atomic CAS lock prevents double-click duplicate sends
      const claimed = this.opts.store.claimDraftForSending(draftId, editedText);
      if (!claimed) return;

      const fuseMs = this.opts.deliveryFuseMs ?? 60_000;
      const ac = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const res = await Promise.race([
          this.opts.gateway.sendMessage(
            {
              chatId: claimed.chatId,
              anchor: claimed.anchor,
              quoteId: claimed.replyToMsgId,
              replyMode: claimed.replyToMsgId ? "quote" : "plain",
              text: claimed.text,
              idempotencyKey: `draft:${claimed.draftId}`,
              markAgentSent: true,
            },
            ac.signal
          ),
          new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
              ac.abort();
              reject(new DeliveryFuseError(`draft_delivery_fuse_exceeded (${fuseMs}ms)`));
            }, fuseMs);
          }),
        ]);

        if (res.delivered) {
          const sentMsgId = res.msgId ?? `sent_${claimed.draftId}`;
          this.opts.store.markDraftSent(claimed.draftId, sentMsgId);
          this.opts.store.recordDelivery({
            chatId: claimed.chatId,
            anchor: claimed.anchor,
            sessionKey: `draft:${claimed.draftId}`,
            sentMsgId,
            summary: claimed.text.slice(0, 300),
            createdAtMs: Date.now(),
          });
          if (claimed.ownerCardMsgId) {
            await this.opts.ownerNotify?.updateCard?.(
              claimed.ownerCardMsgId,
              `✅ 已发送 (msgId: ${sentMsgId})`
            );
          }
        } else {
          const retryable = Boolean(res.notDelivered);
          this.opts.store.markDraftFailed(claimed.draftId, retryable);
          if (claimed.ownerCardMsgId) {
            await this.opts.ownerNotify?.updateCard?.(
              claimed.ownerCardMsgId,
              retryable
                ? `⚠️ 发送失败（确认未送达，可重试）: ${res.errorCode ?? "error"}`
                : `⚠️ 发送状态不确定（已锁定防重复发送）: ${res.errorCode ?? "uncertain"}`
            );
          }
        }
      } catch (err) {
        this.opts.store.markDraftFailed(claimed.draftId, false);
        if (claimed.ownerCardMsgId) {
          await this.opts.ownerNotify?.updateCard?.(
            claimed.ownerCardMsgId,
            `⚠️ 发送超时/状态不确定（已锁定防重发）: ${err instanceof Error ? err.message : String(err)}`
          );
        }
      } finally {
        if (timer) clearTimeout(timer);
      }
    }
  }

  private async executeCoalescedBatch(batch: CoalescedBatch): Promise<TurnSummary> {
    const startedAtMs = Date.now();
    const lastEvent = batch.events[batch.events.length - 1]!;
    const traceId = lastEvent.traceId || `tr_${randomUUID().slice(0, 12)}`;
    const grant = batch.grant;
    const sessionKey = buildSessionKey({
      accountId: batch.principal.accountId,
      chatId: batch.chatId,
      anchor: batch.anchor,
      mode: grant.executionMode,
      profile: grant.profile,
      agent: grant.agent,
      policyRevision: grant.policyRevision,
    });
    const sessionUuid = sessionKeyToUuid(sessionKey);

    const ac = new AbortController();
    const runningEntry: RunningTurnEntry = {
      traceId,
      sessionKey,
      accountId: batch.principal.accountId,
      chatId: batch.chatId,
      anchor: batch.anchor,
      executionMode: grant.executionMode,
      abortController: ac,
      ownerYielded: false,
    };
    this.runningTurns.set(traceId, runningEntry);

    this.observability.emit({
      kind: "turn_lifecycle",
      traceId,
      sessionKey,
      agent: grant.agent,
      phase: "queued",
      detail: { lane: grant.lane, mode: grant.executionMode, profile: grant.profile },
      ts: startedAtMs,
    });

    const dedupeKeys = batch.events
      .map((ev) => this.dedupeKeysByEvent.get(ev))
      .filter((k): k is string => Boolean(k));
    const markAllSideEffect = () => {
      for (const k of dedupeKeys) this.opts.store.markInputSideEffectPossible(k);
    };

    const outputCtrl = new TurnOutputController({
      traceId,
      grant,
      maxDirectMessages: this.opts.maxDirectMessagesPerTurn,
      deliveryFuseMs: this.opts.deliveryFuseMs,
      verifyBeforeDeliver: () => {
        if (this.opts.policy.getPolicyRevision() !== grant.policyRevision) {
          return "policy_revision_changed_before_delivery";
        }
        if (runningEntry.ownerYielded) {
          return "owner_yielded_before_delivery";
        }
        return null;
      },
    });

    const ack = new TurnAcknowledgement(
      this.opts.gateway,
      this.opts.ackReactionEmoji ?? "THINKING",
      !grant.stealth
    );

    let acpSessionId: string | undefined;
    let isError = false;
    let errorMessage: string | undefined;
    let wasCancelled = false;
    let policyStale = false;

    try {
      await this.scheduler.run(
        grant.lane,
        sessionKey,
        async (signal) => {
          // Check 2: Pre-run policy revision check
          if (this.opts.policy.getPolicyRevision() !== grant.policyRevision) {
            policyStale = true;
            return;
          }

          this.observability.registerActiveTurn({
            traceId,
            sessionKey,
            chatId: batch.chatId,
            anchor: batch.anchor,
            agent: grant.agent,
            lane: grant.lane,
            executionMode: grant.executionMode,
            profile: grant.profile,
            startedAtMs: Date.now(),
          });
          this.observability.emit({
            kind: "turn_lifecycle",
            traceId,
            sessionKey,
            agent: grant.agent,
            phase: "started",
            ts: Date.now(),
          });

          if (!grant.stealth) {
            await ack.setAnchor(lastEvent.message.msgId);
          }

          const extraTools = this.opts.extraToolsProvider?.(grant) ?? [];
          const mcpEndpoint = this.mcpHub.registerSession({
            sessionUuid,
            allowedOutputPorts: grant.allowedOutputPorts,
            enableGetContext: Boolean(this.opts.gateway.queryContext),
            extraTools,
          });

          const existingThread = this.opts.store.getThread(sessionKey);
          const handle = await this.opts.acp.ensureSession({
            workerId: grant.agent,
            sessionKey,
            sessionUuid,
            grant,
            mcpEndpoint,
            existingAcpSessionId: existingThread?.acpSessionId,
          });
          acpSessionId = handle.acpSessionId;

          this.opts.store.upsertThread({
            sessionKey,
            sessionUuid,
            accountId: batch.principal.accountId,
            chatId: batch.chatId,
            anchor: batch.anchor,
            agent: grant.agent,
            acpSessionId: handle.acpSessionId,
            policyRevision: grant.policyRevision,
            topicPresence: existingThread?.topicPresence ?? false,
            updatedAtMs: Date.now(),
          });

          let historyNotes: Array<{
            text: string;
            timestampMs: number;
            actorId: string;
            actorName?: string;
          }> = [];
          let ledgerNotes: Array<{ summary: string; createdAtMs: number; sentMsgId: string }> = [];

          if (!existingThread || handle.rebuilt) {
            if (this.opts.gateway.queryContext) {
              try {
                const page = await this.opts.gateway.queryContext(
                  { chatId: batch.chatId, anchor: batch.anchor, limit: 10 },
                  signal
                );
                const currentIds = new Set(batch.events.map((e) => e.message.msgId));
                historyNotes = page.messages
                  .filter((m) => !currentIds.has(m.msgId))
                  .map((m) => ({
                    text: m.text,
                    timestampMs: m.timestampMs,
                    actorId: m.senderId,
                    actorName: m.senderName,
                  }));
              } catch {
                // History bootstrap is best-effort
              }
            }
            ledgerNotes = this.opts.store
              .listRecentDeliveries(batch.chatId, batch.anchor, 5)
              .map((d) => ({
                summary: d.summary,
                createdAtMs: d.createdAtMs,
                sentMsgId: d.sentMsgId,
              }));
          }

          this.mcpHub.bindTurn(sessionUuid, {
            traceId,
            sessionKey,
            sessionUuid,
            chatId: batch.chatId,
            anchor: batch.anchor,
            grant,
            onSendMessage: async (args) => {
              markAllSideEffect();
              const msg: OutboundMessage = {
                chatId: batch.chatId,
                anchor: batch.anchor,
                quoteId: args.quoteMsgId ?? lastEvent.message.msgId,
                replyMode: args.replyMode ?? (batch.anchor !== "main" ? "thread" : "quote"),
                format: args.format ?? "text",
                text: args.text,
                imagePath: args.imagePath,
                filePath: args.filePath,
                idempotencyKey: `${traceId}:send:${outputCtrl.getStats().attemptedCount + 1}`,
                markAgentSent: true,
              };
              const res = await outputCtrl.sendDirect(this.opts.gateway, msg);
              if (res.ok && !res.skippedReason) {
                const sentId = res.msgId ?? `sent_${traceId}_${outputCtrl.getStats().sentCount}`;
                this.opts.store.recordDelivery({
                  chatId: batch.chatId,
                  anchor: batch.anchor,
                  sessionKey,
                  sentMsgId: sentId,
                  summary: args.text.slice(0, 300),
                  createdAtMs: Date.now(),
                });
                if (grant.executionMode === "interactive") {
                  this.opts.store.setTopicPresence(
                    batch.principal.accountId,
                    batch.chatId,
                    batch.anchor,
                    true
                  );
                }
              }
              return res;
            },
            onSubmitDraft: async (args) => {
              if (!outputCtrl.hasPort("submit_draft")) {
                return { ok: false, error: "port_not_granted:submit_draft" };
              }
              if (this.opts.policy.getPolicyRevision() !== grant.policyRevision) {
                return { ok: false, error: "policy_revision_changed_before_delivery" };
              }
              if (runningEntry.ownerYielded) {
                return { ok: false, error: "owner_yielded_before_delivery" };
              }
              markAllSideEffect();
              const draft = this.opts.store.createDraft({
                traceId,
                chatId: batch.chatId,
                anchor: batch.anchor,
                replyToMsgId: args.replyToMsgId ?? lastEvent.message.msgId,
                policyRevision: grant.policyRevision,
                text: args.text,
                reason: args.reason,
                ttlMs: this.opts.draftTtlMs,
              });
              const jumpUrl = await this.opts.gateway
                .getMessageLink?.(batch.chatId, draft.replyToMsgId ?? lastEvent.message.msgId)
                .catch(() => undefined);
              if (this.opts.ownerNotify) {
                const notifyRes = await this.opts.ownerNotify.notify({
                  kind: "draft_approval",
                  title: `建议回复草稿 (${batch.events[0]?.conversation.name ?? batch.chatId})`,
                  body: `${args.reason ? `原因: ${args.reason}\n\n` : ""}${args.text}`,
                  traceId,
                  jumpUrl,
                  draftId: draft.draftId,
                  actions: [
                    { id: "approve", label: "直接发送", style: "primary" },
                    { id: "edit", label: "编辑后发送", style: "default" },
                    { id: "reject", label: "丢弃", style: "danger" },
                  ],
                });
                if (notifyRes.cardMsgId) {
                  this.opts.store.setDraftOwnerCard(draft.draftId, notifyRes.cardMsgId);
                }
              }
              outputCtrl.recordDraftSubmitted(draft.draftId);
              return { ok: true, draftId: draft.draftId };
            },
            onWhisperOwner: async (args) => {
              if (!outputCtrl.hasPort("whisper_owner")) {
                return { ok: false, error: "port_not_granted:whisper_owner" };
              }
              if (this.opts.policy.getPolicyRevision() !== grant.policyRevision) {
                return { ok: false, error: "policy_revision_changed_before_delivery" };
              }
              markAllSideEffect();
              const jumpUrl = await this.opts.gateway
                .getMessageLink?.(batch.chatId, lastEvent.message.msgId)
                .catch(() => undefined);
              await this.opts.ownerNotify?.notify({
                kind: "whisper",
                title: args.title ?? `私信提醒 (${batch.events[0]?.conversation.name ?? batch.chatId})`,
                body: args.text,
                traceId,
                jumpUrl,
              });
              outputCtrl.recordWhisperSent();
              return { ok: true };
            },
            onRecordState: async (args) => {
              if (!outputCtrl.hasPort("record_state")) {
                return { ok: false, error: "port_not_granted:record_state" };
              }
              if (this.opts.onRecordState) {
                const res = await this.opts.onRecordState({
                  traceId,
                  chatId: batch.chatId,
                  anchor: batch.anchor,
                  ...args,
                });
                if (!res.ok) return res;
              }
              outputCtrl.recordStateWritten();
              return { ok: true };
            },
            onGetContext: this.opts.gateway.queryContext
              ? async (args) =>
                  this.opts.gateway.queryContext!(
                    {
                      chatId: batch.chatId,
                      anchor: batch.anchor,
                      cursor: args.cursor,
                      limit: args.limit,
                      messageId: args.messageId,
                    },
                    signal
                  )
              : undefined,
          });

          const envelope: RuntimeTurnEnvelope = buildRuntimeTurnEnvelope({
            traceId,
            grant,
            principal: batch.principal,
            events: batch.events,
            historyNotes,
            ledgerNotes,
          });

          const turnResult = await this.opts.acp.runTurn(
            { traceId, handle, grant, envelope },
            signal
          );
          if (turnResult.cancelled || signal.aborted) {
            wasCancelled = true;
            return;
          }

          // Completion Guard: interactive turn requiring a reply that forgot to call send_message
          const statsAfterFirst = outputCtrl.getStats();
          if (
            grant.requireReply &&
            statsAfterFirst.sentCount === 0 &&
            !statsAfterFirst.deliveryUncertain &&
            outputCtrl.hasPort("direct_reply") &&
            this.opts.policy.getPolicyRevision() === grant.policyRevision
          ) {
            const retryResult = await this.opts.acp.runTurn(
              {
                traceId,
                handle,
                grant,
                envelope,
                extraInstruction:
                  "COMPLETION_GUARD: You finished without calling `send_message`. Please call `send_message` now to deliver your concise reply to the user.",
              },
              signal
            );
            if (retryResult.cancelled || signal.aborted) {
              wasCancelled = true;
            }
          }
        },
        ac.signal
      );
    } catch (err) {
      if (err instanceof AbortError || ac.signal.aborted) {
        wasCancelled = true;
      } else {
        isError = true;
        errorMessage = err instanceof Error ? err.message : String(err);
      }
    } finally {
      this.mcpHub.unbindTurn(sessionUuid, traceId);
      await ack.clear();
      this.runningTurns.delete(traceId);
    }

    const disposition = outputCtrl.settleDisposition({
      executionMode: grant.executionMode,
      isError,
      wasCancelled,
      policyStale,
    });

    // Only emit a fallback message in non-stealth interactive turns with 0 delivery attempts
    if (disposition === "fallback" && !grant.stealth && this.opts.fallbackReplyText) {
      await outputCtrl.sendDirect(this.opts.gateway, {
        chatId: batch.chatId,
        anchor: batch.anchor,
        quoteId: lastEvent.message.msgId,
        replyMode: "quote",
        text: this.opts.fallbackReplyText,
        idempotencyKey: `${traceId}:fallback`,
        markAgentSent: true,
      });
    }

    outputCtrl.close();

    // Release dedupe lock ONLY if no side effect happened and turn failed/cancelled/stale
    if (wasCancelled || isError || policyStale) {
      for (const k of dedupeKeys) {
        this.opts.store.releaseInputIfNoSideEffect(k);
      }
    }

    const finalStats = outputCtrl.getStats();
    const summary: TurnSummary = {
      traceId,
      sessionKey,
      sessionUuid,
      agent: grant.agent,
      acpSessionId,
      executionMode: grant.executionMode,
      disposition,
      sentCount: finalStats.sentCount,
      draftIds: finalStats.draftIds,
      whisperCount: finalStats.whisperCount,
      durationMs: Date.now() - startedAtMs,
      error: errorMessage,
    };

    this.observability.emit({
      kind: "turn_lifecycle",
      traceId,
      sessionKey,
      agent: grant.agent,
      phase: wasCancelled ? "cancelled" : isError ? "failed" : "completed",
      detail: { disposition, sentCount: summary.sentCount, draftCount: summary.draftIds.length },
      ts: Date.now(),
    });
    this.observability.completeActiveTurn(traceId, summary);
    this.opts.onTurnSettled?.(summary);
    return summary;
  }

  private async executeScheduleJob(job: ScheduleJobRow, leaseMs: number): Promise<void> {
    // 1. Live chat existence check
    if (this.opts.gateway.getChatMeta) {
      try {
        const meta = await this.opts.gateway.getChatMeta(job.sourceChatId);
        if (!meta.exists) {
          this.opts.store.pauseJobBySystem(job.jobId, job.fencingToken, "chat_unavailable");
          await this.opts.ownerNotify?.notify({
            kind: "alert",
            title: `定时任务已自动暂停 (${job.jobId})`,
            body: `目标会话 ${job.sourceChatId} 已不可用或不存在，系统已暂停该任务。`,
            traceId: `sched_${job.jobId}`,
          });
          return;
        }
      } catch {
        // If metadata probe transiently fails, proceed to policy check
      }
    }

    // 2. Live Policy re-authorization check against current PolicyConfig
    const payload = safeJsonParse(job.payloadJson);
    const ownerId = this.opts.policy.getConfig().ownerIds[0] ?? "owner";
    const accountId = typeof payload.accountId === "string" ? payload.accountId : "default";
    const syntheticEvent: InboundMessageEvent = {
      type: "message.received",
      seq: 0,
      traceId: `sched_${job.jobId}_${job.fencingToken}`,
      source: "live",
      accountId,
      eventTimeMs: Date.now(),
      message: {
        msgId: `sched_${job.jobId}_${job.fencingToken}`,
        chatId: job.sourceChatId,
        chatType: "group",
        scope: job.sourceAnchor === "main" ? "chat" : "topic",
        anchor: job.sourceAnchor,
        msgType: "text",
        content: typeof payload.prompt === "string" ? payload.prompt : "scheduled check",
      },
      sender: {
        id: ownerId,
        isSelfAccount: true,
        isBot: false,
        isExternal: false,
      },
      conversation: {
        isExternal: false,
        isSelfChat: job.sourceChatId === "self",
      },
      flags: { atMe: false, isGatewayEcho: false },
    };

    const evalRes = this.opts.policy.evaluate(syntheticEvent, { topicPresence: false });
    if (evalRes.grant.verdict !== "allow") {
      this.opts.store.pauseJobBySystem(
        job.jobId,
        job.fencingToken,
        `policy_revoked:${evalRes.grant.ruleName}`
      );
      await this.opts.ownerNotify?.notify({
        kind: "alert",
        title: `定时任务权限已失效 (${job.jobId})`,
        body: `当前规则已不再允许对 ${job.sourceChatId} 执行任务 (${evalRes.grant.ruleName})，系统已自动暂停。`,
        traceId: syntheticEvent.traceId,
      });
      return;
    }

    const occurrenceToken = `${job.jobId}:${job.fencingToken}`;
    const marked = this.opts.store.markJobConsumed(job.jobId, job.fencingToken, occurrenceToken);
    if (!marked) return;

    const heartbeat = setInterval(() => {
      this.opts.store.renewJobLease(job.jobId, job.fencingToken, leaseMs);
    }, Math.max(500, Math.floor(leaseMs / 2)));
    heartbeat.unref();

    const grant: TurnGrant = {
      ...evalRes.grant,
      executionMode: "scheduled",
      lane: "schedule",
      agent: job.agent || evalRes.grant.agent,
      stealth: true,
      requireReply: false,
    };

    const sessionKey = buildSessionKey({
      accountId,
      chatId: job.sourceChatId,
      anchor: job.sourceAnchor,
      mode: "scheduled",
      profile: grant.profile,
      agent: grant.agent,
      policyRevision: grant.policyRevision,
      occurrenceId: occurrenceToken,
    });
    const sessionUuid = sessionKeyToUuid(sessionKey);
    const traceId = syntheticEvent.traceId;

    const outputCtrl = new TurnOutputController({
      traceId,
      grant,
      deliveryFuseMs: this.opts.deliveryFuseMs,
      verifyBeforeDeliver: () =>
        this.opts.policy.getPolicyRevision() !== grant.policyRevision
          ? "policy_revision_changed_before_delivery"
          : null,
    });

    try {
      await this.scheduler.run("schedule", sessionKey, async (signal) => {
        const mcpEndpoint = this.mcpHub.registerSession({
          sessionUuid,
          allowedOutputPorts: grant.allowedOutputPorts,
          enableGetContext: Boolean(this.opts.gateway.queryContext),
          extraTools: this.opts.extraToolsProvider?.(grant) ?? [],
        });

        const handle = await this.opts.acp.ensureSession({
          workerId: grant.agent,
          sessionKey,
          sessionUuid,
          grant,
          mcpEndpoint,
        });

        this.mcpHub.bindTurn(sessionUuid, {
          traceId,
          sessionKey,
          sessionUuid,
          chatId: job.sourceChatId,
          anchor: job.sourceAnchor,
          grant,
          onSendMessage: async (args) =>
            outputCtrl.sendDirect(this.opts.gateway, {
              chatId: job.sourceChatId,
              anchor: job.sourceAnchor,
              text: args.text,
              idempotencyKey: `${traceId}:send:${outputCtrl.getStats().attemptedCount + 1}`,
              markAgentSent: true,
            }),
          onSubmitDraft: async (args) => {
            const draft = this.opts.store.createDraft({
              traceId,
              chatId: job.sourceChatId,
              anchor: job.sourceAnchor,
              policyRevision: grant.policyRevision,
              text: args.text,
              reason: args.reason,
              ttlMs: this.opts.draftTtlMs,
            });
            outputCtrl.recordDraftSubmitted(draft.draftId);
            return { ok: true, draftId: draft.draftId };
          },
          onWhisperOwner: async (args) => {
            await this.opts.ownerNotify?.notify({
              kind: "whisper",
              title: args.title ?? `定时任务汇报 (${job.jobId})`,
              body: args.text,
              traceId,
            });
            outputCtrl.recordWhisperSent();
            return { ok: true };
          },
          onRecordState: async (args) => {
            if (this.opts.onRecordState) {
              const r = await this.opts.onRecordState({
                traceId,
                chatId: job.sourceChatId,
                anchor: job.sourceAnchor,
                ...args,
              });
              if (!r.ok) return r;
            }
            outputCtrl.recordStateWritten();
            return { ok: true };
          },
        });

        const principal: PersonalPrincipal = {
          ...evalRes.principal,
          trigger: "schedule",
        };
        const envelope = buildRuntimeTurnEnvelope({
          traceId,
          grant,
          principal,
          events: [syntheticEvent],
        });
        await this.opts.acp.runTurn({ traceId, handle, grant, envelope }, signal);
      });

      this.opts.store.completeJob(job.jobId, job.fencingToken);
    } finally {
      clearInterval(heartbeat);
      outputCtrl.close();
      this.mcpHub.unbindTurn(sessionUuid, traceId);
      this.mcpHub.unregisterSession(sessionUuid);
    }
  }
}

function safeJsonParse(raw: string): Record<string, unknown> {
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}
