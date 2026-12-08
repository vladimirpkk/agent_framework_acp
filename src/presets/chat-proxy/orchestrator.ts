import { randomUUID } from "node:crypto";
import {
  createDelegateToWorkerTool,
  type DelegateTargetSpec,
} from "../../kernel/delegation.js";
import {
  createAskHumanTool,
  type HumanEscalationBroker,
} from "../../kernel/human-escalation.js";
import type { PermissionBroker } from "../../kernel/permission-broker.js";
import {
  resolveTurnRoute,
  type TurnRouter,
  type WorkerRouteProfile,
} from "../../kernel/router.js";
import type { SessionRuntime, SessionRuntimeSnapshot } from "../../kernel/session-runtime.js";
import type { KernelJobRecord, SessionRecord } from "../../kernel/session-store.js";
import type { AcpPastSessionSummary, PermissionEvaluator, SessionTool } from "../../kernel/types.js";
import { ChatProxyStore, type DraftOutboxRow, type DraftStatus } from "./chat-store.js";
import {
  buildChatSessionTools,
  createChatPermissionEvaluator,
  resolveOutboundFormat,
} from "./chat-tools.js";
import { DualTrackCoalescer, type CoalescedBatch, type CoalescerConfig } from "./coalescer.js";
import {
  DeliveryFuseError,
  TurnAcknowledgement,
  TurnOutputController,
} from "./delivery.js";
import { PolicyEngine, type PolicyConfig, type PolicyEvalContext } from "./policy-engine.js";
import { buildChatTurnEnvelope } from "./provenance.js";
import {
  buildChatSessionKey,
  type ChannelGatewayPort,
  type ControlActionEvent,
  type GatewayEvent,
  type InboundMessageEvent,
  type OutboundMessage,
  type OutputPort,
  type OwnerNotifyPort,
  type PersonalPrincipal,
  type TurnGrant,
  type TurnSummary,
} from "./types.js";

const UPSTREAM_TRANSPORT_ERROR_RE =
  /FAILED_PRECONDITION\s*\(code\s*400\)|User location is not supported for the API use|transport error\s*\([^)]*HTTP\s*(?:400|429|502|503)\)/i;

/**
 * Pre-policy interceptor hook (e.g. `/kk` urgent buzz or custom fast commands).
 * Return `true` to consume the message immediately (skipping PolicyEngine & LLM).
 */
export type ChatEventInterceptor = (
  event: InboundMessageEvent
) => Promise<boolean> | boolean;

/**
 * Non-blocking read-only side-channel observer (e.g. realtime Wiki URL ingest).
 * Runs asynchronously on every non-echo inbound message; errors never affect main chat.
 */
export type ChatEventObserver = (event: InboundMessageEvent) => Promise<void> | void;

export interface ChatProxyOrchestratorOptions {
  /** Layer 1 universal ACP SessionRuntime kernel. */
  runtime: SessionRuntime;
  gateway: ChannelGatewayPort;
  policy: PolicyEngine;
  chatStore?: ChatProxyStore;
  ownerNotify?: OwnerNotifyPort;
  permissionBroker?: PermissionBroker;
  /** Optional override factory for per-turn permission evaluation (e.g. `() => () => "auto_allow"` for skill-governed no-permission mode). */
  permissionEvaluatorFactory?: (grant: TurnGrant) => PermissionEvaluator;
  /** Allow non-owner internal interactive turns (with `direct_reply`) to use `search_directory` & `forward_message` on owner's behalf. Default false. */
  allowPeerDirectoryAndForward?: boolean;
  /** Allowlisted internal group chatIds that Owner turns (self-chat or /g /o) may start a new top-level topic in via `send_message(target_chat_id=...)` (e.g. R&D CR group). */
  allowedCrossChatTargetIds?: string[];
  /** If true, only persist `topicPresence` on real sub-threads (`anchor !== "main"`), preventing main-lobby hijack. Default false. */
  topicPresenceThreadsOnly?: boolean;
  /** Maximum age in ms for `source === "catchup"` backfill events before being ignored as stale (default 5 minutes). */
  maxCatchupAgeMs?: number;
  escalationBroker?: HumanEscalationBroker;
  /** Optional semantic/keyword TurnRouter invoked ONLY for rules with `agent: "auto"`. */
  router?: TurnRouter;
  /** Optional worker profile descriptions used by `TurnRouter` and `delegate_to_worker`. */
  workerProfiles?: WorkerRouteProfile[];
  /** Router call timeout in ms before failing open to fallbackAgent. Default 2500ms. */
  routerTimeoutMs?: number;
  /** Optional specialist target definitions for rules granting `delegateTargets[]`. */
  delegateTargetSpecs?: Record<string, DelegateTargetSpec>;
  /** Pre-policy fast interceptors (e.g. `/kk` urgent buzz). */
  interceptors?: ChatEventInterceptor[];
  /** Non-blocking side-channel observers (e.g. realtime Wiki link ingest). */
  observers?: ChatEventObserver[];
  /** Enable built-in `/stop` and `/clear` control commands for authorized interactive users and owner. Defaults to `true`. */
  enableBuiltInControlCommands?: boolean;
  coalescerConfig?: CoalescerConfig;
  ackReactionEmoji?: string;
  deliveryFuseMs?: number;
  maxDirectMessagesPerTurn?: number;
  dedupeTtlMs?: number;
  draftTtlMs?: number;
  fallbackReplyText?: string;
  schedulePollIntervalMs?: number;
  scheduleLeaseMs?: number;
  onRecordState?: (args: {
    traceId: string;
    chatId: string;
    anchor: string;
    key: string;
    value: Record<string, unknown>;
    summary?: string;
  }) => Promise<{ ok: boolean; error?: string }>;
  extraToolsProvider?: (
    grant: TurnGrant,
    turnCtx?: {
      chatId: string;
      anchor: string;
      principal: PersonalPrincipal;
      traceId: string;
    }
  ) => SessionTool[];
  /** Optional observer invoked after an approved (or edited-and-sent) draft is delivered. */
  onDraftSent?: (args: {
    draft: DraftOutboxRow;
    originalText: string;
    finalText: string;
    edited: boolean;
    sentMsgId: string;
  }) => Promise<void> | void;
  onTurnSettled?: (summary: TurnSummary) => void;
}

export interface ChatProxySnapshot extends SessionRuntimeSnapshot {
  policyRevision: string;
  coalescer: { interactiveBuckets: number; observationBuckets: number };
  pendingDrafts: number;
}

/**
 * Layer 2 Official Chat / Personal Proxy Preset built cleanly on top of `SessionRuntime`.
 *
 * Responsibilities (strictly chat-domain):
 * - Gateway ingress -> Default-Deny PolicyEngine -> DualTrackCoalescer -> OwnerYield
 * - Plugging chat MCP tools (`send_message`, `submit_draft`, `whisper_owner`, `get_context`)
 *   and chat `PermissionEvaluator` into `SessionRuntime.runTurn(...)`
 * - DraftOutbox atomic CAS approval flow + DeliveryFuse + flicker-free TurnAcknowledgement
 * - Scheduled job live re-authorization
 */
interface ActiveTopicInbox {
  traceId: string;
  accountId: string;
  chatId: string;
  anchor: string;
  agent: string;
  pendingEvents: InboundMessageEvent[];
  seenByTurnMsgIds: Set<string>;
  latestBatch?: CoalescedBatch;
}

function formatMidTurnEvents(events: InboundMessageEvent[]): string {
  return events
    .map((e) => {
      const who = e.sender.name || e.sender.id;
      const ts = new Date(e.eventTimeMs || Date.now()).toLocaleTimeString("zh-CN", {
        hour12: false,
      });
      return `- [${ts}] ${who} (msgId=${e.message.msgId}): ${e.message.content}`;
    })
    .join("\n");
}

export class ChatProxyOrchestrator {
  readonly runtime: SessionRuntime;
  readonly chatStore: ChatProxyStore;
  readonly coalescer: DualTrackCoalescer;

  private readonly instanceId = `chat_${randomUUID().slice(0, 8)}`;
  private readonly dedupeKeysByEvent = new WeakMap<InboundMessageEvent, Map<string, string>>();
  private readonly yieldedKeys = new Set<string>();
  private readonly lastRoutedAgentByScope = new Map<string, string>();
  private readonly activeTopicInboxes = new Map<string, ActiveTopicInbox>();
  private scheduleTimer?: ReturnType<typeof setInterval>;
  private started = false;
  private stopped = false;

  constructor(private readonly opts: ChatProxyOrchestratorOptions) {
    this.runtime = opts.runtime;
    this.chatStore = opts.chatStore ?? new ChatProxyStore(opts.runtime.store);
    this.coalescer = new DualTrackCoalescer(
      {
        onDispatch: async (batch) => {
          await this.executeCoalescedBatch(batch);
        },
        onDeferred: async (batch, delayMs, reason) => {
          this.runtime.store.createJob({
            kind: "deferred_observe",
            targetKey: `${batch.chatId}:${batch.anchor}`,
            agent: batch.grant.agent,
            payload: {
              accountId: batch.principal.accountId,
              chatId: batch.chatId,
              anchor: batch.anchor,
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
    this.stopped = false;
    await this.runtime.start();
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
    this.stopped = true;
    this.activeTopicInboxes.clear();
    if (this.scheduleTimer) {
      clearInterval(this.scheduleTimer);
      this.scheduleTimer = undefined;
    }
    this.coalescer.stop();
    await this.opts.gateway.stop();
    await this.runtime.stop();
  }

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

  async handleOwnerYield(accountId: string, chatId: string, anchor: string): Promise<{
    cancelledBufferedEvents: number;
    abortedTurns: number;
    supersededDrafts: number;
    cancelledDelayedReplies: number;
  }> {
    const cancelledBufferedEvents = this.coalescer.cancelObservation(accountId, chatId, anchor);
    const cancelledDelayedReplies = this.runtime.store.cancelJobsByKindAndTarget(
      "delayed_interactive",
      `${accountId}:${chatId}:`,
      true
    );

    const yieldScope = `${accountId}:${chatId}:${anchor}`;
    this.yieldedKeys.add(yieldScope);
    this.chatStore.setTopicPresence(accountId, chatId, anchor, false);

    const abortedTurns = this.runtime.cancelWhere((state) => {
      const m = state.session.metadata;
      return (
        m?.executionMode === "observation" &&
        m?.accountId === accountId &&
        m?.chatId === chatId &&
        m?.anchor === anchor
      );
    });

    const superseded = this.chatStore.supersedePendingDraftsByOwner(chatId, anchor);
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
      cancelledDelayedReplies,
    };
  }

  async runDueSchedulesOnce(nowMs = Date.now()): Promise<number> {
    const leaseMs = this.opts.scheduleLeaseMs ?? 60_000;
    const dueJobs = this.runtime.store.claimDueJobs(this.instanceId, leaseMs, 5, nowMs);
    let processed = 0;
    for (const job of dueJobs) {
      processed += 1;
      await this.executeScheduleJob(job, leaseMs);
    }
    return processed;
  }

  // -------------------- Admin / Console Helpers --------------------

  getSnapshot(): ChatProxySnapshot {
    return {
      ...this.runtime.getSnapshot(),
      policyRevision: this.opts.policy.getPolicyRevision(),
      coalescer: this.coalescer.getPendingStats(),
      pendingDrafts: this.chatStore.listDrafts("pending", 500).length,
    };
  }

  getPolicyConfig(): PolicyConfig {
    return this.opts.policy.getConfig();
  }

  private applyReplySignature(text: string): string {
    const sig = this.opts.policy.getConfig().replySignature?.trim();
    const trimmed = text.trimEnd();
    if (!sig || !trimmed) return text;
    if (trimmed.endsWith(sig)) return trimmed;
    return `${trimmed}\n\n${sig}`;
  }

  updatePolicy(nextConfig: PolicyConfig): string {
    const prevRev = this.opts.policy.getPolicyRevision();
    const prevRules = this.opts.policy.getConfig().rules.length;
    const nextRev = this.opts.policy.updateConfig(nextConfig);
    this.runtime.audit.recordAction({
      category: "policy",
      action: "policy.update",
      actorId: "operator",
      actorName: "Operator",
      target: `policy:${nextRev}`,
      outcome: "ok",
      summary: `Policy updated ${prevRev} -> ${nextRev} (${prevRules} -> ${nextConfig.rules.length} rules)`,
      details: {
        prevRevision: prevRev,
        nextRevision: nextRev,
        prevRuleCount: prevRules,
        nextRuleCount: nextConfig.rules.length,
        passiveRuleCount: nextConfig.passiveRules?.length ?? 0,
      },
    });
    return nextRev;
  }

  simulatePolicy(event: InboundMessageEvent, ctx: PolicyEvalContext) {
    return this.opts.policy.simulate(event, ctx);
  }

  cancelTurn(traceIdOrSessionKey: string): boolean {
    return this.runtime.cancelTurn(traceIdOrSessionKey);
  }

  async listPastSessions(workerId: string, cwd?: string): Promise<AcpPastSessionSummary[]> {
    return this.runtime.listPastSessions(workerId, cwd);
  }

  attachPastSession(args: {
    accountId: string;
    chatId: string;
    anchor: string;
    mode: TurnGrant["executionMode"];
    profile: string;
    agent: string;
    acpSessionId: string;
  }): SessionRecord {
    const policyRevision = this.opts.policy.getPolicyRevision();
    const sessionKey = buildChatSessionKey({
      accountId: args.accountId,
      chatId: args.chatId,
      anchor: args.anchor,
      mode: args.mode,
      profile: args.profile,
      agent: args.agent,
      policyRevision,
    });
    this.chatStore.setTopicPresence(args.accountId, args.chatId, args.anchor, true);
    return this.runtime.attachPastSession({
      sessionKey,
      agent: args.agent,
      acpSessionId: args.acpSessionId,
      revision: policyRevision,
      metadata: {
        accountId: args.accountId,
        chatId: args.chatId,
        anchor: args.anchor,
        executionMode: args.mode,
        profile: args.profile,
      },
    });
  }

  listDrafts(status?: DraftStatus, limit = 50): DraftOutboxRow[] {
    return this.chatStore.listDrafts(status, limit);
  }

  listSessions(limit = 50): SessionRecord[] {
    return this.runtime.listSessions(limit);
  }

  // -------------------- Internal Flow --------------------

  private async handleInboundMessage(event: InboundMessageEvent): Promise<void> {
    const baseAudit = {
      tsMs: event.eventTimeMs || Date.now(),
      accountId: event.accountId,
      chatId: event.message.chatId,
      chatName: event.conversation.name || event.message.chatId,
      chatType: event.message.chatType,
      anchor: event.message.anchor || "main",
      msgId: event.message.msgId,
      source: event.source,
      senderId: event.sender.id,
      senderName: event.sender.name || event.sender.id,
      isOwner: this.opts.policy.isOwner(event.sender.id),
      isExternal: Boolean(event.sender.isExternal || event.conversation.isExternal),
      atMe: Boolean(event.flags.atMe),
      contentPreview: event.message.content ?? "",
      policyRevision: this.opts.policy.getPolicyRevision(),
      passiveRules: [] as string[],
    };

    if (event.flags.isGatewayEcho) {
      this.chatStore.recordInboundAudit({ ...baseAudit, verdict: "echo", ruleName: "gateway_echo" });
      return;
    }

    // 0. Drop stale `catchup` backfill messages (e.g. days-old history replayed on gateway reconnect)
    const maxCatchupAgeMs = this.opts.maxCatchupAgeMs ?? 5 * 60_000;
    if (
      event.source === "catchup" &&
      event.eventTimeMs > 0 &&
      Date.now() - event.eventTimeMs > maxCatchupAgeMs
    ) {
      this.chatStore.recordInboundAudit({
        ...baseAudit,
        verdict: "ignore",
        ruleName: "stale_catchup",
      });
      return;
    }

    // 1. Fire non-blocking side-channel observers (e.g. Wiki link capture)
    for (const observer of this.opts.observers ?? []) {
      void Promise.resolve(observer(event)).catch(() => undefined);
    }

    // 2. Run pre-policy fast interceptors (e.g. `/kk` urgent buzz)
    for (const interceptor of this.opts.interceptors ?? []) {
      const consumed = await interceptor(event);
      if (consumed) {
        this.chatStore.recordInboundAudit({
          ...baseAudit,
          verdict: "intercepted",
          ruleName: "interceptor",
        });
        return;
      }
    }

    // 3. Built-in control commands (`/stop`, `/clear`) for owner and authorized interactive users
    if (this.opts.enableBuiltInControlCommands !== false && this.opts.policy.canUseControlCommands(event)) {
      const rawTrimmed = event.message.content.trim();
      const trimmed = event.flags.atMe
        ? rawTrimmed.replace(/^(?:@\S+\s+)+/, "").trim()
        : rawTrimmed;
      if (trimmed === "/stop") {
        this.chatStore.recordInboundAudit({
          ...baseAudit,
          verdict: "control_cmd",
          ruleName: "builtin:/stop",
        });
        this.runtime.cancelWhere((state) => {
          const m = state.session.metadata;
          return (
            m?.accountId === event.accountId &&
            m?.chatId === event.message.chatId &&
            m?.anchor === event.message.anchor
          );
        });
        this.coalescer.cancelObservation(event.accountId, event.message.chatId, event.message.anchor);
        this.clearActiveTopicPending(event.accountId, event.message.chatId, event.message.anchor);
        return;
      }
      if (trimmed === "/clear") {
        this.chatStore.recordInboundAudit({
          ...baseAudit,
          verdict: "control_cmd",
          ruleName: "builtin:/clear",
        });
        // Cancel any in-flight turn or pending observation first so it cannot race and re-persist the old session
        this.runtime.cancelWhere((state) => {
          const m = state.session.metadata;
          return (
            m?.accountId === event.accountId &&
            m?.chatId === event.message.chatId &&
            m?.anchor === event.message.anchor
          );
        });
        this.coalescer.cancelObservation(event.accountId, event.message.chatId, event.message.anchor);
        this.clearActiveTopicPending(event.accountId, event.message.chatId, event.message.anchor);
        const sessions = this.runtime.listSessions(500);
        for (const s of sessions) {
          if (
            s.metadata.accountId === event.accountId &&
            s.metadata.chatId === event.message.chatId &&
            s.metadata.anchor === event.message.anchor
          ) {
            this.runtime.store.deleteSession(s.sessionKey);
          }
        }
        this.chatStore.setTopicPresence(event.accountId, event.message.chatId, event.message.anchor, false);
        const routePrefix = `${event.accountId}:${event.message.chatId}:${event.message.anchor}:`;
        for (const key of [...this.lastRoutedAgentByScope.keys()]) {
          if (key.startsWith(routePrefix)) this.lastRoutedAgentByScope.delete(key);
        }
        return;
      }
    }

    // 4. OwnerYield when owner manually speaks in a non-self chat without an explicit command or self-@mention
    if (event.sender.isSelfAccount && !event.conversation.isSelfChat) {
      const cmd = this.opts.policy.extractMatchingCommand(
        event.message.content,
        Boolean(event.flags.atMe)
      );
      if (!cmd && !event.flags.atMe) {
        this.chatStore.recordInboundAudit({
          ...baseAudit,
          verdict: "owner_yield",
          ruleName: "owner_yield",
        });
        await this.handleOwnerYield(event.accountId, event.message.chatId, event.message.anchor);
        return;
      }
    }

    const topicPresence = this.chatStore.hasTopicPresence(
      event.accountId,
      event.message.chatId,
      event.message.anchor
    );
    const { principal, grant, passiveGrants } = this.opts.policy.evaluate(event, { topicPresence });

    this.chatStore.recordInboundAudit({
      ...baseAudit,
      verdict: grant.verdict,
      ruleName: grant.ruleName,
      passiveRules: passiveGrants.map((g) => g.ruleName),
      profile: grant.profile,
      agent: grant.agent,
      policyRevision: grant.policyRevision,
    });

    // 5. Enqueue primary grant if allowed
    if (grant.verdict === "allow") {
      this.claimAndEnqueue(event, principal, grant);
    }

    // 6. Independently enqueue orthogonal stealth passive grants (e.g. todo capture on ignore DMs / @me)
    for (const pGrant of passiveGrants) {
      this.claimAndEnqueue(event, principal, pGrant);
    }
  }

  private claimAndEnqueue(
    event: InboundMessageEvent,
    principal: PersonalPrincipal,
    grant: TurnGrant
  ): void {
    const scopeTag = grant.isPassive ? `passive:${grant.ruleName}` : "primary";
    const sessionKey = buildChatSessionKey({
      accountId: event.accountId,
      chatId: event.message.chatId,
      anchor: event.message.anchor,
      mode: grant.executionMode,
      profile: grant.profile,
      agent: grant.agent,
      policyRevision: grant.policyRevision,
      passiveRuleName: grant.isPassive ? grant.ruleName : undefined,
    });

    const dedupeKey = `${event.accountId}:${event.message.chatId}:${event.message.msgId}:${scopeTag}`;
    const claimed = this.runtime.store.claimInput(
      dedupeKey,
      sessionKey,
      this.opts.dedupeTtlMs ?? 10 * 60 * 1000,
      event.eventTimeMs
    );
    if (!claimed) return;

    let map = this.dedupeKeysByEvent.get(event);
    if (!map) {
      map = new Map();
      this.dedupeKeysByEvent.set(event, map);
    }
    map.set(scopeTag, dedupeKey);

    const yieldScope = `${event.accountId}:${event.message.chatId}:${event.message.anchor}`;
    if (!grant.isPassive && grant.executionMode === "interactive") {
      // Fresh inbound message supersedes any stale OwnerYield from an earlier exchange
      this.yieldedKeys.delete(yieldScope);

      const delayMs = grant.replyDelayMs ?? 0;
      if (delayMs > 0) {
        const targetKey = yieldScope;
        const runAtMs = Date.now() + delayMs;
        const existing = this.runtime.store.findActiveJobByKindAndTarget(
          "delayed_interactive",
          targetKey
        );
        if (existing) {
          const prevEvents = Array.isArray(existing.payload.events)
            ? (existing.payload.events as InboundMessageEvent[])
            : [];
          this.runtime.store.updateActiveJob(
            existing.jobId,
            {
              accountId: event.accountId,
              chatId: event.message.chatId,
              anchor: event.message.anchor,
              principal,
              grant,
              events: [...prevEvents, event],
            },
            runAtMs
          );
        } else {
          this.runtime.store.createJob({
            kind: "delayed_interactive",
            targetKey,
            agent: grant.agent,
            payload: {
              accountId: event.accountId,
              chatId: event.message.chatId,
              anchor: event.message.anchor,
              principal,
              grant,
              events: [event],
            },
            runAtMs,
          });
        }
        return;
      }

      // Instant interactive turn (e.g. /g, /o, @mention) cancels any pending delayed auto-reply in this chat
      this.runtime.store.cancelJobsByKindAndTarget(
        "delayed_interactive",
        `${event.accountId}:${event.message.chatId}:`,
        true
      );
    }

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

    if (event.action === "escalation.respond") {
      const escalationId = typeof payload.escalationId === "string" ? payload.escalationId : "";
      if (escalationId) {
        this.opts.escalationBroker?.resolveEscalation(escalationId, {
          answer: typeof payload.answer === "string" ? payload.answer : undefined,
          chosenOptionId:
            typeof payload.chosenOptionId === "string" ? payload.chosenOptionId : undefined,
          respondedBy: typeof payload.respondedBy === "string" ? payload.respondedBy : "owner",
        });
      }
      return;
    }

    if (event.action === "draft.reject") {
      const draftId = typeof payload.draftId === "string" ? payload.draftId : "";
      if (!draftId) return;
      const draft = this.chatStore.getDraft(draftId);
      if (this.chatStore.rejectDraft(draftId)) {
        this.runtime.audit.recordAction({
          traceId: draft?.traceId,
          category: "draft",
          action: "draft.reject",
          actorId: "owner",
          target: draft?.chatId ?? draftId,
          outcome: "denied",
          summary: `Draft ${draftId} rejected`,
          details: { draftId, textPreview: draft?.text?.slice(0, 200) },
        });
        if (draft?.ownerCardMsgId) {
          await this.opts.ownerNotify?.updateCard?.(draft.ownerCardMsgId, "🗑️ 草稿已丢弃");
        }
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

      const existingBeforeClaim = this.chatStore.getDraft(draftId);
      const originalDraftText = existingBeforeClaim?.text ?? "";
      const claimed = this.chatStore.claimDraftForSending(draftId, editedText);
      if (!claimed) return;

      const fuseMs = this.opts.deliveryFuseMs ?? 60_000;
      const ac = new AbortController();
      let timer: ReturnType<typeof setTimeout> | undefined;
      const finalDraftText = this.applyReplySignature(claimed.text);
      try {
        const res = await Promise.race([
          this.opts.gateway.sendMessage(
            {
              chatId: claimed.chatId,
              anchor: claimed.anchor,
              quoteId: claimed.replyToMsgId,
              replyMode: claimed.replyToMsgId ? "quote" : "plain",
              format: resolveOutboundFormat(finalDraftText),
              text: finalDraftText,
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
          this.chatStore.markDraftSent(claimed.draftId, sentMsgId);
          this.chatStore.recordDelivery({
            chatId: claimed.chatId,
            anchor: claimed.anchor,
            sessionKey: `draft:${claimed.draftId}`,
            sentMsgId,
            summary: claimed.text.slice(0, 300),
            createdAtMs: Date.now(),
          });
          this.runtime.audit.recordAction({
            traceId: claimed.traceId,
            category: "draft",
            action: event.action,
            actorId: "owner",
            target: claimed.chatId,
            outcome: "ok",
            summary: `Draft ${claimed.draftId} sent (${sentMsgId}): ${claimed.text.slice(0, 140)}`,
            details: { draftId: claimed.draftId, sentMsgId, edited: event.action === "draft.edit_and_send" },
          });
          if (claimed.ownerCardMsgId) {
            await this.opts.ownerNotify?.updateCard?.(
              claimed.ownerCardMsgId,
              `✅ 已发送 (msgId: ${sentMsgId})`
            );
          }
          if (this.opts.onDraftSent) {
            void Promise.resolve(
              this.opts.onDraftSent({
                draft: claimed,
                originalText: originalDraftText,
                finalText: claimed.text,
                edited: event.action === "draft.edit_and_send" && originalDraftText !== claimed.text,
                sentMsgId,
              })
            ).catch(() => {});
          }
        } else {
          const retryable = Boolean(res.notDelivered);
          this.chatStore.markDraftFailed(claimed.draftId, retryable);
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
        this.chatStore.markDraftFailed(claimed.draftId, false);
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

  /**
   * Re-validates an in-flight turn's authorization when `policy.yaml` hot-reloads mid-turn.
   * Fast-paths in O(1) when policyRevision is unchanged. When policyRevision changes, re-evaluates
   * the triggering event against the new policy so unrelated rule edits NEVER kill an in-flight
   * turn or block delivery, while genuine revocations (deny/ignore or port removal) still fail closed.
   */
  private checkPolicyStillAuthorizes(
    event: InboundMessageEvent,
    originalGrant: TurnGrant,
    requiredPort?: OutputPort
  ): string | null {
    if (this.opts.policy.getPolicyRevision() === originalGrant.policyRevision) {
      return null;
    }
    const topicPresence = this.chatStore.hasTopicPresence(
      event.accountId,
      event.message.chatId,
      event.message.anchor
    );
    const reeval = this.opts.policy.evaluate(event, { topicPresence });
    const freshGrant = originalGrant.isPassive
      ? reeval.passiveGrants.find((g) => g.ruleName === originalGrant.ruleName) ??
        reeval.passiveGrants.find(
          (g) =>
            g.verdict === "allow" &&
            (!requiredPort || g.allowedOutputPorts.includes(requiredPort))
        )
      : reeval.grant;

    if (!freshGrant || freshGrant.verdict !== "allow") {
      return "policy_revoked_before_delivery";
    }
    if (requiredPort && !freshGrant.allowedOutputPorts.includes(requiredPort)) {
      return `policy_port_revoked_before_delivery:${requiredPort}`;
    }
    return null;
  }

  private clearActiveTopicPending(accountId: string, chatId: string, anchor: string): void {
    for (const inbox of this.activeTopicInboxes.values()) {
      if (inbox.accountId === accountId && inbox.chatId === chatId && inbox.anchor === anchor) {
        inbox.pendingEvents.length = 0;
        inbox.latestBatch = undefined;
      }
    }
  }

  private async executeCoalescedBatch(batch: CoalescedBatch): Promise<TurnSummary | undefined> {
    const lastEvent = batch.events[batch.events.length - 1]!;
    const traceId = lastEvent.traceId || `tr_${randomUUID().slice(0, 12)}`;
    const baseGrant = batch.grant;
    const scopeTag = baseGrant.isPassive ? `passive:${baseGrant.ruleName}` : "primary";

    // Active-topic mid-turn inbox coalescing (non-passive interactive turns only):
    // If an interactive turn for this exact (account, chat, anchor, agent) is already running,
    // buffer the new events into that turn's live inbox instead of spawning N stacked turns.
    const activeTopicKey =
      !baseGrant.isPassive && baseGrant.executionMode === "interactive"
        ? `${batch.principal.accountId}:${batch.chatId}:${batch.anchor}:${baseGrant.agent}`
        : undefined;

    if (activeTopicKey) {
      const existingInbox = this.activeTopicInboxes.get(activeTopicKey);
      if (existingInbox) {
        const knownIds = new Set(existingInbox.pendingEvents.map((e) => e.message.msgId));
        let added = 0;
        for (const ev of batch.events) {
          if (!knownIds.has(ev.message.msgId) && !existingInbox.seenByTurnMsgIds.has(ev.message.msgId)) {
            existingInbox.pendingEvents.push(ev);
            knownIds.add(ev.message.msgId);
            added += 1;
          }
        }
        existingInbox.latestBatch = batch;
        if (added > 0) {
          this.runtime.audit.recordAction({
            traceId: existingInbox.traceId,
            category: "inbound",
            action: "mid_turn_buffered",
            actorId: batch.principal.actorId,
            actorName: batch.principal.actorName,
            target: batch.chatId,
            outcome: "ok",
            summary: `Buffered ${added} mid-turn message(s) into active turn ${existingInbox.traceId}`,
            details: {
              chatId: batch.chatId,
              anchor: batch.anchor,
              msgIds: batch.events.map((e) => e.message.msgId),
              totalPending: existingInbox.pendingEvents.length,
            },
          });
        }
        return undefined;
      }
    }

    const activeInbox: ActiveTopicInbox | undefined = activeTopicKey
      ? {
          traceId,
          accountId: batch.principal.accountId,
          chatId: batch.chatId,
          anchor: batch.anchor,
          agent: baseGrant.agent,
          pendingEvents: [],
          seenByTurnMsgIds: new Set(batch.events.map((e) => e.message.msgId)),
        }
      : undefined;
    if (activeTopicKey && activeInbox) {
      this.activeTopicInboxes.set(activeTopicKey, activeInbox);
    }

    let wasCancelled = false;
    try {
      return await this.runCoalescedBatchInner(batch, traceId, scopeTag, activeInbox, (cancelled) => {
        wasCancelled = cancelled;
      });
    } finally {
      if (activeTopicKey && activeInbox) {
        if (this.activeTopicInboxes.get(activeTopicKey) === activeInbox) {
          this.activeTopicInboxes.delete(activeTopicKey);
        }
        const remaining = activeInbox.pendingEvents.filter(
          (e) => !activeInbox.seenByTurnMsgIds.has(e.message.msgId)
        );
        if (!this.stopped && !wasCancelled && remaining.length > 0 && activeInbox.latestBatch) {
          const latestEv = remaining[remaining.length - 1]!;
          const freshEval = this.opts.policy.evaluate(latestEv, {
            topicPresence: this.chatStore.hasTopicPresence(
              activeInbox.accountId,
              activeInbox.chatId,
              activeInbox.anchor
            ),
          });
          if (freshEval.grant.verdict === "allow") {
            const mergedBatch: CoalescedBatch = {
              ...activeInbox.latestBatch,
              principal: freshEval.principal,
              grant: freshEval.grant,
              events: remaining,
            };
            void this.executeCoalescedBatch(mergedBatch).catch(() => undefined);
          }
        }
      }
    }
  }

  private async runCoalescedBatchInner(
    batch: CoalescedBatch,
    traceId: string,
    scopeTag: string,
    activeInbox: ActiveTopicInbox | undefined,
    onCancelledState: (wasCancelled: boolean) => void
  ): Promise<TurnSummary> {
    const lastEvent = batch.events[batch.events.length - 1]!;
    const baseGrant = batch.grant;

    // Dynamic routing ONLY when rule explicitly sets `agent: "auto"` + `candidateAgents[]`
    let resolvedAgent = baseGrant.agent;
    let resolvedModel = baseGrant.model;
    let resolvedAgentMode = baseGrant.agentMode;
    let resolvedSystemPrompt = baseGrant.systemPrompt;

    if (baseGrant.agent === "auto" && baseGrant.candidateAgents?.length) {
      const routeScopeKey = `${batch.principal.accountId}:${batch.chatId}:${batch.anchor}:${baseGrant.executionMode}:${baseGrant.profile}:${scopeTag}`;
      const profileMap = new Map((this.opts.workerProfiles ?? []).map((p) => [p.id, p]));
      const candidates: WorkerRouteProfile[] = baseGrant.candidateAgents.map(
        (id) => profileMap.get(id) ?? { id, description: id }
      );
      const inputPreview = batch.events.map((e) => e.message.content).join("\n");
      const routed = await resolveTurnRoute({
        traceId,
        scopeKey: routeScopeKey,
        inputPreview,
        candidates,
        router: this.opts.router,
        previousAgent: this.lastRoutedAgentByScope.get(routeScopeKey),
        fallbackAgent: baseGrant.fallbackAgent,
        sticky: baseGrant.stickyRouting ?? true,
        timeoutMs: this.opts.routerTimeoutMs,
        metadata: {
          chatId: batch.chatId,
          anchor: batch.anchor,
          ruleName: baseGrant.ruleName,
          profile: baseGrant.profile,
        },
        observability: this.runtime.observability,
      });
      resolvedAgent = routed.agent;
      this.lastRoutedAgentByScope.set(routeScopeKey, routed.agent);
      resolvedModel = resolvedModel ?? routed.profile?.model;
      resolvedAgentMode = resolvedAgentMode ?? routed.profile?.agentMode;
      resolvedSystemPrompt = resolvedSystemPrompt ?? routed.profile?.systemPrompt;
    }

    const grant: TurnGrant = {
      ...baseGrant,
      agent: resolvedAgent,
      model: resolvedModel,
      agentMode: resolvedAgentMode,
      systemPrompt: resolvedSystemPrompt,
    };

    const sessionKey = buildChatSessionKey({
      accountId: batch.principal.accountId,
      chatId: batch.chatId,
      anchor: batch.anchor,
      mode: grant.executionMode,
      profile: grant.profile,
      agent: grant.agent,
      policyRevision: grant.policyRevision,
      passiveRuleName: grant.isPassive ? grant.ruleName : undefined,
    });
    const yieldScope = `${batch.principal.accountId}:${batch.chatId}:${batch.anchor}`;
    this.yieldedKeys.delete(yieldScope);

    for (const ev of batch.events) {
      this.chatStore.linkInboundAuditTrace(ev.message.chatId, ev.message.msgId, traceId, sessionKey);
    }

    const dedupeKeys = batch.events
      .map((ev) => this.dedupeKeysByEvent.get(ev)?.get(scopeTag))
      .filter((k): k is string => Boolean(k));
    const markAllSideEffect = () => {
      for (const k of dedupeKeys) this.runtime.store.markInputSideEffectPossible(k);
    };

    const consumeUnreadMidTurnEvents = (
      channel: "build_prompt" | "send_message" | "tool_piggyback"
    ): InboundMessageEvent[] => {
      if (!activeInbox || activeInbox.pendingEvents.length === 0) return [];
      const unread = activeInbox.pendingEvents.filter(
        (e) => !activeInbox.seenByTurnMsgIds.has(e.message.msgId)
      );
      if (unread.length === 0) return [];
      for (const ev of unread) {
        activeInbox.seenByTurnMsgIds.add(ev.message.msgId);
        this.chatStore.linkInboundAuditTrace(ev.message.chatId, ev.message.msgId, traceId, sessionKey);
        const dk = this.dedupeKeysByEvent.get(ev)?.get(scopeTag);
        if (dk && !dedupeKeys.includes(dk)) dedupeKeys.push(dk);
      }
      this.runtime.audit.recordAction({
        traceId,
        sessionKey,
        category: "inbound",
        action: `mid_turn_injected.${channel}`,
        actorId: grant.agent,
        target: batch.chatId,
        outcome: "ok",
        summary: `Injected ${unread.length} mid-turn topic message(s) via ${channel}`,
        details: {
          channel,
          msgIds: unread.map((e) => e.message.msgId),
          previews: unread.map((e) => e.message.content.slice(0, 120)),
        },
      });
      return unread;
    };

    const outputCtrl = new TurnOutputController({
      traceId,
      grant,
      maxDirectMessages: this.opts.maxDirectMessagesPerTurn,
      deliveryFuseMs: this.opts.deliveryFuseMs,
      verifyBeforeDeliver: () => {
        const policyErr = this.checkPolicyStillAuthorizes(lastEvent, grant, "direct_reply");
        if (policyErr) return policyErr;
        if (grant.executionMode === "observation" && this.yieldedKeys.has(yieldScope)) {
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
    let forwardAttemptCount = 0;

    const allowlistedCrossTargets = batch.principal.isOwner
      ? (this.opts.allowedCrossChatTargetIds ?? []).map((s) => s.trim()).filter(Boolean)
      : [];
    const crossTargetSet = new Set(allowlistedCrossTargets);

    const chatTools = buildChatSessionTools({
      grant,
      allowedCrossChatTargetIds: allowlistedCrossTargets,
      onSendMessage: async (args) => {
        // Pre-delivery guard: if new unseen messages arrived in this topic while the agent was working,
        // pause this send ONCE and hand the new messages directly to the running turn so it incorporates
        // them before posting an outdated reply.
        const midTurnUnread = consumeUnreadMidTurnEvents("send_message");
        if (midTurnUnread.length > 0) {
          return {
            ok: false,
            error: [
              `new_topic_messages_arrived: 暂停本次发送——在你处理期间，本话题刚收到 ${midTurnUnread.length} 条新补充消息（旧消息未发出）：`,
              formatMidTurnEvents(midTurnUnread),
              "请先吸收上述新信息并核对是否需要调整方案/补改代码或更新回复；确认无误后重新调用 `send_message` 即可正常发出。",
            ].join("\n"),
          };
        }

        const requestedTarget = args.targetChatId?.trim();
        const isCrossChat = Boolean(requestedTarget && requestedTarget !== batch.chatId);
        if (isCrossChat) {
          if (!batch.principal.isOwner || !crossTargetSet.has(requestedTarget!)) {
            return { ok: false, error: `cross_chat_target_not_allowed:${requestedTarget}` };
          }
          if (this.opts.gateway.getChatMeta) {
            try {
              const meta = await this.opts.gateway.getChatMeta(requestedTarget!);
              if (meta.isExternal) {
                return { ok: false, error: "cross_chat_external_target_denied" };
              }
            } catch {
              // Allow if metadata lookup fails on an explicitly configured internal allowlist ID
            }
          }
        }

        const targetChatId = isCrossChat ? requestedTarget! : batch.chatId;
        const targetAnchor = isCrossChat ? "main" : batch.anchor;
        const targetReplyMode = isCrossChat
          ? "plain"
          : (args.replyMode ?? (batch.anchor !== "main" ? "thread" : "quote"));

        markAllSideEffect();
        const finalText = this.applyReplySignature(args.text);
        const msg: OutboundMessage = {
          chatId: targetChatId,
          anchor: targetAnchor,
          quoteId:
            isCrossChat || targetReplyMode === "plain"
              ? undefined
              : (args.quoteMsgId ?? lastEvent.message.msgId),
          replyMode: targetReplyMode,
          format: resolveOutboundFormat(finalText, args.format),
          text: finalText,
          mentions: args.mentions,
          imagePath: args.imagePath,
          filePath: args.filePath,
          idempotencyKey: `${traceId}:send:${outputCtrl.getStats().attemptedCount + 1}`,
          markAgentSent: true,
        };
        const res = await outputCtrl.sendDirect(this.opts.gateway, msg);
        if (res.ok && !res.skippedReason) {
          const sentId = res.msgId ?? `sent_${traceId}_${outputCtrl.getStats().sentCount}`;
          // Auto-activate topicPresence on any newly created top-level group topic (cross-chat OR same-chat plain post)
          // so reviewers replying inside the new CR topic wake the agent automatically without re-@mentioning!
          if (
            res.msgId &&
            targetReplyMode === "plain" &&
            (isCrossChat || batch.principal.chatType === "group" || batch.principal.chatType === "topic_group")
          ) {
            this.chatStore.setTopicPresence(batch.principal.accountId, targetChatId, res.msgId, true);
          }
          this.chatStore.recordDelivery({
            chatId: targetChatId,
            anchor: targetReplyMode === "plain" && res.msgId ? res.msgId : targetAnchor,
            sessionKey,
            sentMsgId: sentId,
            summary: args.text.slice(0, 300),
            createdAtMs: Date.now(),
          });
          this.runtime.audit.recordAction({
            traceId,
            sessionKey,
            category: "outbound",
            action: isCrossChat ? "send_message.cross_chat" : "send_message",
            actorId: grant.agent,
            actorName: batch.principal.actorName ?? batch.principal.actorId,
            target: isCrossChat ? targetChatId : (batch.events[0]?.conversation.name ?? batch.chatId),
            outcome: "ok",
            summary: args.text.slice(0, 200),
            details: {
              chatId: targetChatId,
              msgId: sentId,
              format: msg.format,
              replyMode: msg.replyMode,
              crossChat: isCrossChat,
              mentions: msg.mentions ?? [],
            },
          });
          if (
            !isCrossChat &&
            grant.executionMode === "interactive" &&
            (!this.opts.topicPresenceThreadsOnly || batch.anchor !== "main")
          ) {
            this.chatStore.setTopicPresence(
              batch.principal.accountId,
              batch.chatId,
              batch.anchor,
              true
            );
          }
        } else if (!res.ok) {
          this.runtime.audit.recordAction({
            traceId,
            sessionKey,
            category: "outbound",
            action: "send_message",
            actorId: grant.agent,
            target: batch.chatId,
            outcome: "error",
            summary: `send_message failed: ${res.error ?? "unknown"}`,
            details: { chatId: batch.chatId, error: res.error, textPreview: args.text.slice(0, 120) },
          });
        }
        return res;
      },
      onSubmitDraft: async (args) => {
        if (!outputCtrl.hasPort("submit_draft")) {
          return { ok: false, error: "port_not_granted:submit_draft" };
        }
        const policyErr = this.checkPolicyStillAuthorizes(lastEvent, grant, "submit_draft");
        if (policyErr) {
          return { ok: false, error: policyErr };
        }
        if (this.yieldedKeys.has(yieldScope)) {
          return { ok: false, error: "owner_yielded_before_delivery" };
        }
        markAllSideEffect();
        const draft = this.chatStore.createDraft({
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
            this.chatStore.setDraftOwnerCard(draft.draftId, notifyRes.cardMsgId);
          }
        }
        outputCtrl.recordDraftSubmitted(draft.draftId);
        this.runtime.audit.recordAction({
          traceId,
          sessionKey,
          category: "draft",
          action: "draft.submit",
          actorId: grant.agent,
          target: batch.events[0]?.conversation.name ?? batch.chatId,
          outcome: "pending",
          summary: args.text.slice(0, 180),
          details: { draftId: draft.draftId, reason: args.reason, chatId: batch.chatId, jumpUrl },
        });
        return { ok: true, draftId: draft.draftId };
      },
      onWhisperOwner: async (args) => {
        if (!outputCtrl.hasPort("whisper_owner")) {
          return { ok: false, error: "port_not_granted:whisper_owner" };
        }
        const policyErr = this.checkPolicyStillAuthorizes(lastEvent, grant, "whisper_owner");
        if (policyErr) {
          return { ok: false, error: policyErr };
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
        this.runtime.audit.recordAction({
          traceId,
          sessionKey,
          category: "whisper",
          action: "whisper_owner",
          actorId: grant.agent,
          target: "owner",
          outcome: "ok",
          summary: `${args.title ? `[${args.title}] ` : ""}${args.text.slice(0, 180)}`,
          details: { chatId: batch.chatId, urgency: args.urgency, jumpUrl },
        });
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
            this.opts.gateway.queryContext!({
              chatId: batch.chatId,
              anchor: batch.anchor,
              cursor: args.cursor,
              limit: args.limit,
              messageId: args.messageId,
            })
        : undefined,
      onListChatMembers: this.opts.gateway.listChatMembers
        ? async (args) => {
            const reqChatId = args.chatId?.trim();
            const targetChatId =
              reqChatId && reqChatId !== batch.chatId && crossTargetSet.has(reqChatId)
                ? reqChatId
                : batch.chatId;
            const members = await this.opts.gateway.listChatMembers!(
              targetChatId,
              args.query,
              args.limit
            );
            this.runtime.audit.recordAction({
              traceId,
              sessionKey,
              category: "directory",
              action: "list_chat_members",
              actorId: batch.principal.actorId,
              actorName: batch.principal.actorName,
              target: targetChatId,
              outcome: "ok",
              summary: `list_chat_members(${args.query ?? "*"}) -> ${members.length} members`,
              details: { chatId: targetChatId, query: args.query, count: members.length },
            });
            return members;
          }
        : undefined,
      onSearchDirectory:
        (batch.principal.isOwner ||
          (this.opts.allowPeerDirectoryAndForward && !batch.principal.isExternalChat)) &&
        this.opts.gateway.searchDirectory
          ? async (args) => {
              const results = await this.opts.gateway.searchDirectory!(args.query, args.limit);
              this.runtime.audit.recordAction({
                traceId,
                sessionKey,
                category: "directory",
                action: "search_directory",
                actorId: batch.principal.actorId,
                actorName: batch.principal.actorName,
                target: args.query,
                outcome: "ok",
                summary: `search_directory("${args.query}") -> ${results.length} hits`,
                details: { query: args.query, count: results.length },
              });
              return results;
            }
          : undefined,
      onForwardMessages:
        (batch.principal.isOwner ||
          (this.opts.allowPeerDirectoryAndForward && !batch.principal.isExternalChat)) &&
        grant.allowedOutputPorts.includes("direct_reply") &&
        this.opts.gateway.forwardMessages
          ? async (args) => {
              if (!outputCtrl.hasPort("direct_reply")) {
                return { ok: false, error: "port_not_granted:direct_reply" };
              }
              const policyErr = this.checkPolicyStillAuthorizes(lastEvent, grant, "direct_reply");
              if (policyErr) {
                return { ok: false, error: policyErr };
              }
              if (this.yieldedKeys.has(yieldScope)) {
                return { ok: false, error: "owner_yielded_before_delivery" };
              }
              markAllSideEffect();
              forwardAttemptCount += 1;
              if (forwardAttemptCount > 5) {
                return { ok: false, error: "max_forwards_per_run_exceeded" };
              }
              const res = await this.opts.gateway.forwardMessages!({
                messageIds: args.messageIds,
                targetChatId: args.targetChatId,
                targetUserId: args.targetUserId,
                merge: args.merge,
                idempotencyKey: `${traceId}:forward:${forwardAttemptCount}`,
              });
              this.runtime.audit.recordAction({
                traceId,
                sessionKey,
                category: "forward",
                action: args.merge ? "forward_message.merge" : "forward_message.single",
                actorId: batch.principal.actorId,
                actorName: batch.principal.actorName,
                target: res.targetChatId ?? args.targetChatId ?? args.targetUserId ?? "",
                outcome: res.delivered ? "ok" : "error",
                summary: res.delivered
                  ? `Forwarded ${args.messageIds.length} msg(s) -> ${res.targetChatId ?? args.targetUserId}`
                  : `Forward failed: ${res.errorCode ?? "unknown"}`,
                details: {
                  messageIds: args.messageIds,
                  targetChatId: res.targetChatId ?? args.targetChatId,
                  targetUserId: args.targetUserId,
                  merge: Boolean(args.merge),
                  msgIds: res.msgIds ?? [],
                  errorCode: res.errorCode,
                },
              });
              if (!res.delivered) {
                return { ok: false, error: res.errorCode ?? "gateway_forward_failed" };
              }
              return { ok: true, result: res };
            }
          : undefined,
    });

    const extraTools =
      this.opts.extraToolsProvider?.(grant, {
        chatId: batch.chatId,
        anchor: batch.anchor,
        principal: batch.principal,
        traceId,
      }) ?? [];
    const escalationTools =
      this.opts.escalationBroker && grant.allowedOutputPorts.includes("whisper_owner")
        ? [createAskHumanTool(this.opts.escalationBroker)]
        : [];
    const parentPermEvaluator =
      this.opts.permissionEvaluatorFactory?.(grant) ??
      createChatPermissionEvaluator(grant, Boolean(this.opts.ownerNotify));

    const delegationTools: SessionTool[] = [];
    if (grant.delegateTargets?.length) {
      const profileMap = new Map((this.opts.workerProfiles ?? []).map((p) => [p.id, p]));
      const targetSpecs: DelegateTargetSpec[] = grant.delegateTargets.map((name) => {
        const explicit = this.opts.delegateTargetSpecs?.[name];
        if (explicit) return explicit;
        const prof = profileMap.get(name);
        return {
          name,
          agent: name,
          description: prof?.description ?? `Specialist worker ${name}`,
          model: prof?.model,
          agentMode: prof?.agentMode,
          systemPrompt: prof?.systemPrompt,
        };
      });
      delegationTools.push(
        createDelegateToWorkerTool({
          runtime: this.runtime,
          targets: targetSpecs,
          parentPermissionEvaluator: parentPermEvaluator,
        })
      );
    }

    const rawTools = [...chatTools, ...escalationTools, ...delegationTools, ...extraTools];
    // Piggyback any newly arrived topic messages onto non-send_message MCP tool results
    // so long-running turns (e.g. after `delegate_to_worker` or `get_context`) see updates immediately.
    const wrappedTools: SessionTool[] = activeInbox
      ? rawTools.map((tool) => {
          if (tool.definition.name === "send_message") return tool;
          return {
            definition: tool.definition,
            handler: async (args, ctx) => {
              const result = await tool.handler(args, ctx);
              const unread = consumeUnreadMidTurnEvents("tool_piggyback");
              if (unread.length === 0) return result;
              return {
                ...result,
                content: [
                  ...result.content,
                  {
                    type: "text" as const,
                    text:
                      `\n\n[⚠️ 本话题新补充消息（在你刚才工作期间收到，请直接并入当前任务处理）]\n` +
                      formatMidTurnEvents(unread),
                  },
                ],
              };
            },
          };
        })
      : rawTools;

    // Delegate core execution to Layer 1 universal `SessionRuntime`!
    const execResult = await this.runtime.runTurn({
      traceId,
      session: {
        sessionKey,
        agent: grant.agent,
        lane: grant.lane,
        model: grant.model,
        agentMode: grant.agentMode,
        systemPrompt: grant.systemPrompt,
        revision: grant.policyRevision,
        metadata: {
          accountId: batch.principal.accountId,
          chatId: batch.chatId,
          anchor: batch.anchor,
          actorId: batch.principal.actorId,
          isOwner: batch.principal.isOwner,
          isSelfChat: batch.principal.isSelfChat,
          isExternalChat: batch.principal.isExternalChat,
          executionMode: grant.executionMode,
          isPassive: Boolean(grant.isPassive),
          ruleName: grant.ruleName,
          profile: grant.profile,
          browser: grant.browser,
          memoryScopes: grant.memoryScopes,
        },
      },
      tools: wrappedTools,
      permissionEvaluator: parentPermEvaluator,
      hooks: {
        beforeExecute: async () => {
          if (this.checkPolicyStillAuthorizes(lastEvent, grant) !== null) {
            return { proceed: false, reason: "policy_stale" };
          }
          if (!grant.stealth) {
            await ack.setAnchor(lastEvent.message.msgId);
          }
          return { proceed: true };
        },
        buildPrompt: async ({ existingSession, handle, signal }) => {
          // Fold any messages that arrived while waiting for session/lane initialization right into this turn's prompt
          const earlyArrivals = consumeUnreadMidTurnEvents("build_prompt");
          const promptEvents = earlyArrivals.length > 0 ? [...batch.events, ...earlyArrivals] : batch.events;

          let historyNotes: Array<{
            msgId?: string;
            text: string;
            timestampMs: number;
            actorId: string;
            actorName?: string;
          }> = [];
          let ledgerNotes: Array<{ summary: string; createdAtMs: number; sentMsgId: string }> = [];

          if (!existingSession || handle.rebuilt) {
            if (this.opts.gateway.queryContext) {
              try {
                const page = await this.opts.gateway.queryContext(
                  { chatId: batch.chatId, anchor: batch.anchor, limit: 10 },
                  signal
                );
                const currentIds = new Set(promptEvents.map((e) => e.message.msgId));
                historyNotes = page.messages
                  .filter((m) => !currentIds.has(m.msgId))
                  .map((m) => ({
                    msgId: m.msgId,
                    text: m.text,
                    timestampMs: m.timestampMs,
                    actorId: m.senderId,
                    actorName: m.senderName,
                  }));
              } catch {
                // Best-effort history bootstrap
              }
            }
            ledgerNotes = this.chatStore
              .listRecentDeliveries(batch.chatId, batch.anchor, 5)
              .map((d) => ({
                summary: d.summary,
                createdAtMs: d.createdAtMs,
                sentMsgId: d.sentMsgId,
              }));
          }

          return buildChatTurnEnvelope({
            traceId,
            sessionKey,
            grant,
            principal: batch.principal,
            events: promptEvents,
            historyNotes,
            ledgerNotes,
          });
        },
        afterAcpTurn: async (_ctx, firstRes) => {
          const stats = outputCtrl.getStats();
          if (
            UPSTREAM_TRANSPORT_ERROR_RE.test(firstRes.assistantText ?? "") &&
            stats.sentCount === 0 &&
            !stats.deliveryUncertain &&
            this.checkPolicyStillAuthorizes(lastEvent, grant) === null
          ) {
            await new Promise((r) => setTimeout(r, 1500));
            return {
              retryInstruction:
                "TRANSIENT_UPSTREAM_RETRY: The previous model step hit a transient upstream transport/location error before completing. Please resume cleanly and complete the request.",
            };
          }
          if (
            grant.requireReply &&
            stats.sentCount === 0 &&
            !stats.deliveryUncertain &&
            outputCtrl.hasPort("direct_reply") &&
            this.checkPolicyStillAuthorizes(lastEvent, grant, "direct_reply") === null
          ) {
            return {
              retryInstruction:
                "COMPLETION_GUARD: You finished without calling `send_message`. Please call `send_message` now to deliver your concise reply to the user.",
            };
          }
          return undefined;
        },
        onFinally: async () => {
          await ack.clear();
        },
      },
    });

    const policyStale = execResult.status === "aborted_pre_run" && execResult.abortReason === "policy_stale";
    const wasCancelled = execResult.status === "cancelled";
    onCancelledState(wasCancelled);
    const isError = execResult.status === "failed";

    const disposition = outputCtrl.settleDisposition({
      executionMode: grant.executionMode,
      isError,
      wasCancelled,
      policyStale,
    });

    if (disposition === "fallback" && !grant.stealth && this.opts.fallbackReplyText) {
      await outputCtrl.sendDirect(this.opts.gateway, {
        chatId: batch.chatId,
        anchor: batch.anchor,
        quoteId: lastEvent.message.msgId,
        replyMode: "quote",
        text: this.applyReplySignature(this.opts.fallbackReplyText),
        idempotencyKey: `${traceId}:fallback`,
        markAgentSent: true,
      });
    }

    outputCtrl.close();

    if (wasCancelled || isError || policyStale) {
      for (const k of dedupeKeys) {
        this.runtime.store.releaseInputIfNoSideEffect(k);
      }
    }

    const finalStats = outputCtrl.getStats();
    const upstreamErrText = UPSTREAM_TRANSPORT_ERROR_RE.test(execResult.assistantText ?? "")
      ? (execResult.assistantText ?? "").trim().slice(0, 260)
      : undefined;
    if (
      (upstreamErrText || (isError && !wasCancelled && !policyStale)) &&
      grant.executionMode === "interactive" &&
      this.opts.ownerNotify
    ) {
      const chatLabel = batch.events[0]?.conversation.name ?? batch.chatId;
      const errDetail = upstreamErrText ?? execResult.error ?? "unknown_turn_error";
      const sentNote =
        finalStats.sentCount > 0
          ? `已发出 ${finalStats.sentCount} 条回复，但后续收尾步骤（如建待办/发审批卡）可能被中断`
          : "本轮尚未发出任何群/私聊回复（已自动重试 1 次仍失败）";
      void this.opts.ownerNotify
        .notify({
          kind: "alert",
          title: `模型上游异常提醒（${chatLabel}）`,
          body: [
            `会话: ${chatLabel} (${batch.chatId} / anchor=${batch.anchor})`,
            `Worker: ${grant.agent}`,
            `状态: ${sentNote}`,
            `错误: ${errDetail}`,
          ].join("\n"),
          traceId,
        })
        .catch(() => {});
    }

    const summary: TurnSummary = {
      traceId,
      sessionKey,
      sessionUuid: execResult.sessionUuid,
      agent: grant.agent,
      acpSessionId: execResult.acpSessionId,
      executionMode: grant.executionMode,
      disposition,
      sentCount: finalStats.sentCount,
      draftIds: finalStats.draftIds,
      whisperCount: finalStats.whisperCount,
      durationMs: execResult.durationMs,
      error: execResult.error,
    };

    this.opts.onTurnSettled?.(summary);
    return summary;
  }

  private async executeScheduleJob(job: KernelJobRecord, leaseMs: number): Promise<void> {
    if (job.kind === "delayed_interactive") {
      const accountId =
        typeof job.payload.accountId === "string" ? job.payload.accountId : "default";
      const chatId = typeof job.payload.chatId === "string" ? job.payload.chatId : "";
      const anchor = typeof job.payload.anchor === "string" ? job.payload.anchor : "main";
      const events = Array.isArray(job.payload.events)
        ? (job.payload.events as InboundMessageEvent[])
        : [];
      const principal = job.payload.principal as PersonalPrincipal | undefined;
      const grant = job.payload.grant as TurnGrant | undefined;

      // Mark completed up front so a delayed auto-reply can never fire twice
      this.runtime.store.completeJob(job.jobId, job.fencingToken);

      if (!chatId || !principal || !grant || events.length === 0) return;
      const yieldScope = `${accountId}:${chatId}:${anchor}`;
      if (this.yieldedKeys.has(yieldScope)) return;

      // Re-evaluate latest event against current policy to honor hot-reloaded rules / revocations
      const latestEvent = events[events.length - 1]!;
      const freshEval = this.opts.policy.evaluate(latestEvent, {
        topicPresence: this.chatStore.hasTopicPresence(accountId, chatId, anchor),
      });
      if (freshEval.grant.verdict !== "allow") return;

      await this.executeCoalescedBatch({
        bucketKey: `${accountId}:${chatId}:${anchor}`,
        track: "interactive",
        chatId,
        anchor,
        principal: freshEval.principal,
        grant: freshEval.grant,
        events,
      });
      return;
    }

    const chatId =
      typeof job.payload.chatId === "string"
        ? job.payload.chatId
        : job.targetKey.split(":")[0] ?? job.targetKey;
    const anchor =
      typeof job.payload.anchor === "string"
        ? job.payload.anchor
        : job.targetKey.split(":")[1] ?? "main";

    if (this.opts.gateway.getChatMeta) {
      try {
        const meta = await this.opts.gateway.getChatMeta(chatId);
        if (!meta.exists) {
          this.runtime.store.pauseJob(job.jobId, job.fencingToken, "system", "chat_unavailable");
          await this.opts.ownerNotify?.notify({
            kind: "alert",
            title: `定时任务已自动暂停 (${job.jobId})`,
            body: `目标会话 ${chatId} 已不可用或不存在，系统已暂停该任务。`,
            traceId: `sched_${job.jobId}`,
          });
          return;
        }
      } catch {
        // Proceed to policy re-auth on transient metadata error
      }
    }

    const ownerId = this.opts.policy.getConfig().ownerIds[0] ?? "owner";
    const accountId = typeof job.payload.accountId === "string" ? job.payload.accountId : "default";
    const syntheticEvent: InboundMessageEvent = {
      type: "message.received",
      seq: 0,
      traceId: `sched_${job.jobId}_${job.fencingToken}`,
      source: "live",
      accountId,
      eventTimeMs: Date.now(),
      message: {
        msgId: `sched_${job.jobId}_${job.fencingToken}`,
        chatId,
        chatType: "group",
        scope: anchor === "main" ? "chat" : "topic",
        anchor,
        msgType: "text",
        content: typeof job.payload.prompt === "string" ? job.payload.prompt : "scheduled check",
      },
      sender: { id: ownerId, isSelfAccount: true, isBot: false, isExternal: false },
      conversation: { isExternal: false, isSelfChat: chatId === "self" },
      flags: { atMe: false, isGatewayEcho: false },
    };

    const evalRes = this.opts.policy.evaluate(syntheticEvent, { topicPresence: false });
    if (evalRes.grant.verdict !== "allow") {
      this.runtime.store.pauseJob(
        job.jobId,
        job.fencingToken,
        "system",
        `policy_revoked:${evalRes.grant.ruleName}`
      );
      await this.opts.ownerNotify?.notify({
        kind: "alert",
        title: `定时任务权限已失效 (${job.jobId})`,
        body: `当前规则已不再允许对 ${chatId} 执行任务 (${evalRes.grant.ruleName})，系统已自动暂停。`,
        traceId: syntheticEvent.traceId,
      });
      return;
    }

    const occurrenceToken = `${job.jobId}:${job.fencingToken}`;
    if (!this.runtime.store.markJobConsumed(job.jobId, job.fencingToken, occurrenceToken)) return;

    const heartbeat = setInterval(() => {
      this.runtime.store.renewJobLease(job.jobId, job.fencingToken, leaseMs);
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

    const sessionKey = buildChatSessionKey({
      accountId,
      chatId,
      anchor,
      mode: "scheduled",
      profile: grant.profile,
      agent: grant.agent,
      policyRevision: grant.policyRevision,
      occurrenceId: occurrenceToken,
    });
    const traceId = syntheticEvent.traceId;
    const outputCtrl = new TurnOutputController({
      traceId,
      grant,
      deliveryFuseMs: this.opts.deliveryFuseMs,
      verifyBeforeDeliver: () =>
        this.checkPolicyStillAuthorizes(syntheticEvent, grant, "direct_reply"),
    });

    const tools = buildChatSessionTools({
      grant,
      onSendMessage: async (args) => {
        const finalText = this.applyReplySignature(args.text);
        return outputCtrl.sendDirect(this.opts.gateway, {
          chatId,
          anchor,
          replyMode: args.replyMode,
          format: resolveOutboundFormat(finalText, args.format),
          text: finalText,
          mentions: args.mentions,
          imagePath: args.imagePath,
          filePath: args.filePath,
          idempotencyKey: `${traceId}:send:${outputCtrl.getStats().attemptedCount + 1}`,
          markAgentSent: true,
        });
      },
      onSubmitDraft: async (args) => {
        const draft = this.chatStore.createDraft({
          traceId,
          chatId,
          anchor,
          policyRevision: grant.policyRevision,
          text: args.text,
          reason: args.reason,
          ttlMs: this.opts.draftTtlMs,
        });
        outputCtrl.recordDraftSubmitted(draft.draftId);
        this.runtime.audit.recordAction({
          traceId,
          sessionKey,
          category: "draft",
          action: "draft.submit",
          actorId: grant.agent,
          target: chatId,
          outcome: "pending",
          summary: args.text.slice(0, 180),
          details: { draftId: draft.draftId, reason: args.reason, chatId, jobId: job.jobId },
        });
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
        this.runtime.audit.recordAction({
          traceId,
          sessionKey,
          category: "whisper",
          action: "whisper_owner",
          actorId: grant.agent,
          target: "owner",
          outcome: "ok",
          summary: `${args.title ? `[${args.title}] ` : ""}${args.text.slice(0, 180)}`,
          details: { chatId, urgency: args.urgency, jobId: job.jobId },
        });
        return { ok: true };
      },
      onRecordState: async (args) => {
        if (this.opts.onRecordState) {
          const r = await this.opts.onRecordState({ traceId, chatId, anchor, ...args });
          if (!r.ok) return r;
        }
        outputCtrl.recordStateWritten();
        return { ok: true };
      },
    });

    const principal: PersonalPrincipal = { ...evalRes.principal, trigger: "schedule" };

    try {
      await this.runtime.runTurn({
        traceId,
        session: {
          sessionKey,
          agent: grant.agent,
          lane: "schedule",
          model: grant.model,
          agentMode: grant.agentMode,
          revision: grant.policyRevision,
          metadata: { accountId, chatId, anchor, executionMode: "scheduled", profile: grant.profile },
        },
        prompt: buildChatTurnEnvelope({
          traceId,
          sessionKey,
          grant,
          principal,
          events: [syntheticEvent],
        }),
        tools: [...tools, ...(this.opts.extraToolsProvider?.(grant) ?? [])],
        permissionEvaluator:
          this.opts.permissionEvaluatorFactory?.(grant) ??
          createChatPermissionEvaluator(grant, Boolean(this.opts.ownerNotify)),
      });
      this.runtime.store.completeJob(job.jobId, job.fencingToken);
    } finally {
      clearInterval(heartbeat);
      outputCtrl.close();
    }
  }
}

/** Convenient alias preserving domain naming for Personal Proxy apps. */
export { ChatProxyOrchestrator as PersonalAgentOrchestrator };
