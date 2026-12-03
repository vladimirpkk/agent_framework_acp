import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { AcpBackend, AcpSessionHandle, AcpTurnInput, AcpTurnResult } from "../src/acp/types.js";
import type {
  ChannelGatewayPort,
  OutboundMessage,
  OwnerNotification,
  OwnerNotifyPort,
} from "../src/channel/types.js";
import type { GatewayEvent, InboundMessageEvent, TurnSummary } from "../src/core/types.js";
import { SessionMcpHub } from "../src/mcp/session-mcp-hub.js";
import { PolicyEngine, type PolicyConfig } from "../src/policy/engine.js";
import { PersonalAgentOrchestrator } from "../src/runtime/orchestrator.js";
import { RuntimeStore } from "../src/store/runtime-store.js";

function makePolicy(): PolicyConfig {
  return {
    ownerIds: ["ou_owner"],
    principals: { rd: ["ou_alice"] },
    scopes: {
      rd_groups: ["oc_rd"],
      watch_groups: ["oc_watch"],
    },
    modeDefaults: {
      interactive: {
        agent: "codex",
        profile: "collab_ro",
        stealth: false,
        requireReply: true,
        ports: ["direct_reply"],
        memoryScopes: ["shared"],
        browser: "none",
      },
      observation: {
        agent: "codex",
        profile: "observer_ro",
        stealth: true,
        requireReply: false,
        ports: ["submit_draft", "whisper_owner", "record_state", "silent"],
        memoryScopes: ["shared"],
        browser: "none",
      },
    },
    rules: [
      {
        name: "owner_codex",
        who: ["owner"],
        where: ["*"],
        trigger: "command:/o",
        mode: "interactive",
        agent: "codex",
        profile: "owner",
        ports: ["direct_reply"],
        memoryScopes: ["personal", "shared"],
        browser: "full",
      },
      {
        name: "owner_agy",
        who: ["owner"],
        where: ["*"],
        trigger: "command:/g",
        mode: "interactive",
        agent: "agy",
        profile: "owner",
        ports: ["direct_reply"],
        memoryScopes: ["personal", "shared"],
        browser: "full",
      },
      {
        name: "rd_agy_anywhere",
        who: ["@rd"],
        where: ["*"],
        trigger: "command:/g",
        mode: "interactive",
        agent: "agy",
        profile: "rd_ro",
        ports: ["direct_reply"],
        memoryScopes: ["shared"],
      },
      {
        name: "rd_mention_only",
        who: ["*"],
        where: ["#rd_groups"],
        trigger: "mention_only",
        mode: "interactive",
        agent: "codex",
        profile: "collab_ro",
      },
      {
        name: "watch_observer",
        who: ["*"],
        where: ["#watch_groups"],
        trigger: "unmentioned",
        mode: "observation",
        agent: "codex",
        profile: "observer_ro",
      },
    ],
  };
}

function makeHarness(
  onTurn: (
    input: AcpTurnInput,
    hub: SessionMcpHub,
    signal?: AbortSignal
  ) => Promise<AcpTurnResult>,
  options?: { chatExists?: (chatId: string) => boolean }
) {
  let emitGateway!: (ev: GatewayEvent) => Promise<void>;
  const sentMessages: OutboundMessage[] = [];
  const reactions: string[] = [];
  const ownerCards: OwnerNotification[] = [];
  const cardUpdates: Array<{ cardMsgId: string; statusText: string }> = [];
  const settled: TurnSummary[] = [];
  const ensuredSessions: Array<{ workerId: string; existingAcpSessionId?: string; sessionKey: string }> = [];

  const gateway: ChannelGatewayPort = {
    provider: "mock-lark",
    async start(onEvent) {
      emitGateway = async (ev) => {
        await onEvent(ev);
      };
    },
    async stop() {},
    async sendMessage(msg) {
      sentMessages.push(msg);
      return { delivered: true, msgId: `om_sent_${sentMessages.length}` };
    },
    async addReaction(msgId, emoji) {
      reactions.push(`+${msgId}:${emoji}`);
    },
    async removeReaction(msgId, emoji) {
      reactions.push(`-${msgId}:${emoji}`);
    },
    async getMessageLink(chatId, msgId) {
      return `https://feishu.cn/chat/${chatId}/msg/${msgId}`;
    },
    async getChatMeta(chatId) {
      const exists = options?.chatExists ? options.chatExists(chatId) : true;
      return { chatId, exists, isExternal: false, isSelfChat: chatId === "self" };
    },
  };

  const ownerNotify: OwnerNotifyPort = {
    async notify(n) {
      ownerCards.push(n);
      return { cardMsgId: `om_card_${ownerCards.length}` };
    },
    async updateCard(cardMsgId, statusText) {
      cardUpdates.push({ cardMsgId, statusText });
    },
  };

  const mcpHub = new SessionMcpHub();
  const store = new RuntimeStore(":memory:");
  const policy = new PolicyEngine(makePolicy());

  let sessionSeq = 0;
  const acp: AcpBackend = {
    async ensureSession(args) {
      ensuredSessions.push({
        workerId: args.workerId,
        existingAcpSessionId: args.existingAcpSessionId,
        sessionKey: args.sessionKey,
      });
      const acpSessionId = args.existingAcpSessionId ?? `acp_sess_${++sessionSeq}`;
      return {
        workerId: args.workerId,
        sessionKey: args.sessionKey,
        sessionUuid: args.sessionUuid,
        acpSessionId,
        resumed: Boolean(args.existingAcpSessionId),
        rebuilt: false,
      };
    },
    async runTurn(input, signal) {
      return onTurn(input, mcpHub, signal);
    },
    async shutdown() {},
  };

  const orch = new PersonalAgentOrchestrator({
    gateway,
    acp,
    policy,
    store,
    ownerNotify,
    mcpHub,
    coalescerConfig: {
      interactiveWindowMs: 10,
      observationDebounceMs: 10,
    },
    onTurnSettled: (s) => settled.push(s),
  });

  return {
    orch,
    store,
    policy,
    mcpHub,
    sentMessages,
    reactions,
    ownerCards,
    cardUpdates,
    settled,
    ensuredSessions,
    emit: (ev: GatewayEvent) => emitGateway(ev),
    waitForSettledCount: async (count: number) => {
      const deadline = Date.now() + 2000;
      while (settled.length < count && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 10));
      }
      assert.ok(settled.length >= count, `Expected ${count} settled turns, got ${settled.length}`);
    },
  };
}

function makeMsg(overrides: Partial<InboundMessageEvent["message"]> & {
  senderId?: string;
  isSelfAccount?: boolean;
  atMe?: boolean;
  seq?: number;
}): InboundMessageEvent {
  return {
    type: "message.received",
    seq: overrides.seq ?? 1,
    traceId: `tr_${overrides.msgId ?? "m1"}`,
    source: "live",
    accountId: "acc_1",
    eventTimeMs: Date.now(),
    message: {
      msgId: overrides.msgId ?? "om_1",
      chatId: overrides.chatId ?? "oc_ignore_group",
      chatType: overrides.chatType ?? "group",
      scope: overrides.scope ?? "chat",
      anchor: overrides.anchor ?? "main",
      msgType: "text",
      content: overrides.content ?? "hello",
    },
    sender: {
      id: overrides.senderId ?? "ou_alice",
      name: "Alice",
      isSelfAccount: overrides.isSelfAccount ?? false,
      isBot: false,
      isExternal: false,
    },
    conversation: {
      name: "Group",
      isExternal: false,
      isSelfChat: false,
    },
    flags: {
      atMe: overrides.atMe ?? false,
      isGatewayEcho: false,
    },
  };
}

describe("PersonalAgentOrchestrator end-to-end", () => {
  it("routes /g in an ignore group to agy, runs completion guard if needed, and activates TopicPresence", async () => {
    let turnCalls = 0;
    const h = makeHarness(async (input, hub) => {
      turnCalls += 1;
      // First call intentionally forgets to call send_message -> completionGuard retries once
      if (turnCalls === 1 && !input.extraInstruction) {
        return { stopReason: "end_turn", assistantText: "thought only", cancelled: false };
      }
      const res = await hub.invokeTool(input.handle.sessionUuid, "send_message", {
        text: `Reply from ${input.handle.workerId}: ${input.envelope.items[0]?.text}`,
      });
      assert.equal(res.isError, undefined);
      return { stopReason: "end_turn", assistantText: "done", cancelled: false };
    });

    await h.orch.start();
    try {
      await h.emit(
        makeMsg({
          msgId: "om_cmd_1",
          chatId: "oc_ignore_group",
          senderId: "ou_alice",
          content: "/g explain ACP",
        })
      );
      await h.waitForSettledCount(1);

      assert.equal(turnCalls, 2); // initial + completionGuard
      assert.equal(h.settled[0]?.agent, "agy");
      assert.equal(h.settled[0]?.disposition, "answered");
      assert.equal(h.sentMessages.length, 1);
      assert.equal(h.sentMessages[0]?.text, "Reply from agy: explain ACP");
      // Reaction added and cleaned up
      assert.deepEqual(h.reactions, ["+om_cmd_1:THINKING", "-om_cmd_1:THINKING"]);
      // Topic presence activated & delivery ledger written
      assert.equal(h.store.hasTopicPresence("acc_1", "oc_ignore_group", "main"), true);
      assert.equal(h.store.listRecentDeliveries("oc_ignore_group", "main").length, 1);
    } finally {
      await h.orch.stop();
      h.store.close();
    }
  });

  it("handles stealth observation -> draft approval -> CAS double-click protection", async () => {
    const h = makeHarness(async (input, hub) => {
      // Trying direct_reply in observation must fail
      const blocked = await hub.invokeTool(input.handle.sessionUuid, "send_message", {
        text: "illegal direct send",
      });
      assert.equal(blocked.isError, true);

      // Submit draft succeeds
      const res = await hub.invokeTool(input.handle.sessionUuid, "submit_draft", {
        text: "I can help check the release log!",
        reason: "Peer asked about release failure",
      });
      assert.equal(res.isError, undefined);
      return { stopReason: "end_turn", assistantText: "", cancelled: false };
    });

    await h.orch.start();
    try {
      await h.emit(
        makeMsg({
          msgId: "om_obs_1",
          chatId: "oc_watch",
          senderId: "ou_bob",
          content: "Anyone know why prod release failed?",
        })
      );
      await h.waitForSettledCount(1);

      assert.equal(h.settled[0]?.disposition, "drafted");
      assert.equal(h.reactions.length, 0); // stealth=true -> ZERO reactions
      assert.equal(h.sentMessages.length, 0); // NOT sent to group yet
      assert.equal(h.ownerCards.length, 1);
      const draftId = h.ownerCards[0]!.draftId!;
      assert.ok(h.ownerCards[0]?.jumpUrl?.includes("om_obs_1"));

      // Simulate owner double-clicking Approve simultaneously
      const approveEv: GatewayEvent = {
        type: "control.action",
        seq: 2,
        traceId: "tr_approve",
        accountId: "acc_1",
        eventTimeMs: Date.now(),
        action: "draft.approve",
        payload: { draftId },
      };
      await Promise.all([h.emit(approveEv), h.emit(approveEv)]);

      // Exactly ONE message sent to source group
      assert.equal(h.sentMessages.length, 1);
      assert.equal(h.sentMessages[0]?.text, "I can help check the release log!");
      assert.equal(h.store.getDraft(draftId)?.status, "sent");
      assert.ok(h.cardUpdates.some((u) => u.statusText.includes("已发送")));
    } finally {
      await h.orch.stop();
      h.store.close();
    }
  });

  it("triggers OwnerYield: aborts in-flight observation turn and supersedes pending drafts", async () => {
    let observedAborted = false;
    let notifyObserveStarted!: () => void;
    const observeStarted = new Promise<void>((r) => {
      notifyObserveStarted = r;
    });

    const h = makeHarness(async (_input, _hub, signal) => {
      notifyObserveStarted();
      await new Promise<void>((resolve) => {
        if (signal?.aborted) {
          observedAborted = true;
          resolve();
          return;
        }
        signal?.addEventListener(
          "abort",
          () => {
            observedAborted = true;
            resolve();
          },
          { once: true }
        );
      });
      return { stopReason: "cancelled", assistantText: "", cancelled: true };
    });

    await h.orch.start();
    try {
      // Pre-create a pending draft in oc_watch
      const existingDraft = h.store.createDraft({
        traceId: "tr_old",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: h.policy.getPolicyRevision(),
        text: "Old pending draft",
        ownerCardMsgId: "om_card_old",
      });

      // Start an observation turn in oc_watch
      await h.emit(
        makeMsg({
          msgId: "om_obs_2",
          chatId: "oc_watch",
          senderId: "ou_bob",
          content: "Who can help?",
        })
      );
      await observeStarted;

      // Owner manually replies in oc_watch (no /o or /g command) -> OwnerYield!
      await h.emit(
        makeMsg({
          seq: 2,
          msgId: "om_owner_manual",
          chatId: "oc_watch",
          senderId: "ou_owner",
          isSelfAccount: true,
          content: "I am already handling this!",
        })
      );

      await h.waitForSettledCount(1);
      assert.equal(observedAborted, true);
      assert.equal(h.settled[0]?.disposition, "cancelled");
      assert.equal(h.store.getDraft(existingDraft.draftId)?.status, "superseded_by_owner");
      assert.ok(h.cardUpdates.some((u) => u.cardMsgId === "om_card_old" && u.statusText.includes("作废")));
    } finally {
      await h.orch.stop();
      h.store.close();
    }
  });

  it("supports past-session attach (session/load resume) and scheduled job live re-auth", async () => {
    let chatExists = true;
    const h = makeHarness(
      async (input, hub) => {
        if (input.grant.allowedOutputPorts.includes("direct_reply")) {
          await hub.invokeTool(input.handle.sessionUuid, "send_message", {
            text: `Resumed ${input.handle.acpSessionId}`,
          });
        } else {
          await hub.invokeTool(input.handle.sessionUuid, "whisper_owner", {
            text: `Scheduled report from ${input.handle.sessionKey}`,
          });
        }
        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
      },
      { chatExists: () => chatExists }
    );

    await h.orch.start();
    try {
      // 1. Attach an existing past ACP session to oc_rd
      h.orch.attachPastSession({
        accountId: "acc_1",
        chatId: "oc_rd",
        anchor: "main",
        mode: "interactive",
        profile: "collab_ro",
        agent: "codex",
        acpSessionId: "acp_historic_777",
      });

      await h.emit(
        makeMsg({
          msgId: "om_resume_1",
          chatId: "oc_rd",
          senderId: "ou_alice",
          atMe: true,
          content: "continue our earlier investigation",
        })
      );
      await h.waitForSettledCount(1);

      assert.equal(h.ensuredSessions[0]?.existingAcpSessionId, "acp_historic_777");
      assert.equal(h.sentMessages[0]?.text, "Resumed acp_historic_777");

      // 2. Scheduled job in authorized chat executes in isolated occurrence sessionKey
      const okJob = h.store.createJob({
        kind: "once",
        sourceChatId: "oc_watch",
        sourceAnchor: "main",
        agent: "codex",
        payload: { accountId: "acc_1", prompt: "summarize status" },
        runAtMs: Date.now() - 100,
      });
      const ran = await h.orch.runDueSchedulesOnce();
      assert.equal(ran, 1);
      assert.equal(h.store.getJob(okJob.jobId)?.status, "completed");
      assert.ok(h.ensuredSessions[1]?.sessionKey.includes(`:occ:`));

      // 3. Scheduled job for an unavailable chat is paused by system + alerts owner
      chatExists = false;
      const missingJob = h.store.createJob({
        kind: "once",
        sourceChatId: "oc_deleted",
        sourceAnchor: "main",
        agent: "codex",
        payload: { accountId: "acc_1", prompt: "ping" },
        runAtMs: Date.now() - 100,
      });
      await h.orch.runDueSchedulesOnce();
      const paused = h.store.getJob(missingJob.jobId);
      assert.equal(paused?.status, "paused");
      assert.equal(paused?.pausedBy, "system");
      assert.equal(paused?.pauseReason, "chat_unavailable");
      assert.ok(h.ownerCards.some((c) => c.kind === "alert" && c.title.includes(missingJob.jobId)));
    } finally {
      await h.orch.stop();
      h.store.close();
    }
  });
});
