import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  KernelStore,
  SessionRuntime,
  type AcpBackend,
  type AcpTurnInput,
  type AcpTurnResult,
} from "../src/kernel/index.js";
import {
  ChatProxyOrchestrator,
  PolicyEngine,
  type ChannelGatewayPort,
  type GatewayEvent,
  type InboundMessageEvent,
  type OutboundMessage,
  type OwnerNotification,
  type OwnerNotifyPort,
  type PolicyConfig,
  type TurnSummary,
} from "../src/presets/chat-proxy/index.js";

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
    runtime: SessionRuntime,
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
    async queryContext() {
      return { messages: [], complete: true };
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

  const kernelStore = new KernelStore(":memory:");
  const policy = new PolicyEngine(makePolicy());

  let sessionSeq = 0;
  let runtime!: SessionRuntime;
  const acp: AcpBackend = {
    async ensureSession(args) {
      ensuredSessions.push({
        workerId: args.session.agent,
        existingAcpSessionId: args.existingAcpSessionId,
        sessionKey: args.session.sessionKey,
      });
      const acpSessionId = args.existingAcpSessionId ?? `acp_sess_${++sessionSeq}`;
      return {
        workerId: args.session.agent,
        sessionKey: args.session.sessionKey,
        sessionUuid: args.sessionUuid,
        acpSessionId,
        resumed: Boolean(args.existingAcpSessionId),
        rebuilt: false,
      };
    },
    async runTurn(input, signal) {
      return onTurn(input, runtime, signal);
    },
    async shutdown() {},
  };

  runtime = new SessionRuntime({
    acp,
    store: kernelStore,
    lanes: { interactive: 4, observe: 2, schedule: 2 },
  });

  const orch = new ChatProxyOrchestrator({
    runtime,
    gateway,
    policy,
    ownerNotify,
    coalescerConfig: {
      interactiveWindowMs: 10,
      observationDebounceMs: 10,
    },
    onTurnSettled: (s) => settled.push(s),
  });

  return {
    orch,
    runtime,
    kernelStore,
    policy,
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

function makeMsg(
  overrides: Partial<InboundMessageEvent["message"]> & {
    senderId?: string;
    isSelfAccount?: boolean;
    atMe?: boolean;
    seq?: number;
  }
): InboundMessageEvent {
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

describe("ChatProxyOrchestrator (Layer 2 preset on SessionRuntime)", () => {
  it("routes /g in an ignore group to agy, runs completion guard if needed, and activates TopicPresence", async () => {
    let turnCalls = 0;
    const h = makeHarness(async (input, runtime) => {
      turnCalls += 1;
      if (turnCalls === 1 && !input.extraInstruction) {
        return { stopReason: "end_turn", assistantText: "thought only", cancelled: false };
      }
      const env = typeof input.prompt === "string" ? null : input.prompt;
      const res = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
        text: `Reply from ${input.handle.workerId}: ${env?.items[0]?.text}`,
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

      assert.equal(turnCalls, 2);
      assert.equal(h.settled[0]?.agent, "agy");
      assert.equal(h.settled[0]?.disposition, "answered");
      assert.equal(h.sentMessages.length, 1);
      assert.equal(h.sentMessages[0]?.text, "Reply from agy: explain ACP");
      assert.deepEqual(h.reactions, ["+om_cmd_1:THINKING", "-om_cmd_1:THINKING"]);
      assert.equal(h.orch.chatStore.hasTopicPresence("acc_1", "oc_ignore_group", "main"), true);
      assert.equal(h.orch.chatStore.listRecentDeliveries("oc_ignore_group", "main").length, 1);
    } finally {
      await h.orch.stop();
      h.kernelStore.close();
    }
  });

  it("handles stealth observation -> draft approval -> CAS double-click protection", async () => {
    const h = makeHarness(async (input, runtime) => {
      const blocked = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
        text: "illegal direct send",
      });
      assert.equal(blocked.isError, true);

      const res = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "submit_draft", {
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
      assert.equal(h.reactions.length, 0);
      assert.equal(h.sentMessages.length, 0);
      assert.equal(h.ownerCards.length, 1);
      const draftId = h.ownerCards[0]!.draftId!;
      assert.ok(h.ownerCards[0]?.jumpUrl?.includes("om_obs_1"));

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

      assert.equal(h.sentMessages.length, 1);
      assert.equal(h.sentMessages[0]?.text, "I can help check the release log!");
      assert.equal(h.orch.chatStore.getDraft(draftId)?.status, "sent");
      assert.ok(h.cardUpdates.some((u) => u.statusText.includes("已发送")));
    } finally {
      await h.orch.stop();
      h.kernelStore.close();
    }
  });

  it("triggers OwnerYield: aborts in-flight observation turn via SessionRuntime and supersedes pending drafts", async () => {
    let observedAborted = false;
    let notifyObserveStarted!: () => void;
    const observeStarted = new Promise<void>((r) => {
      notifyObserveStarted = r;
    });

    const h = makeHarness(async (_input, _runtime, signal) => {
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
      const existingDraft = h.orch.chatStore.createDraft({
        traceId: "tr_old",
        chatId: "oc_watch",
        anchor: "main",
        policyRevision: h.policy.getPolicyRevision(),
        text: "Old pending draft",
        ownerCardMsgId: "om_card_old",
      });

      await h.emit(
        makeMsg({
          msgId: "om_obs_2",
          chatId: "oc_watch",
          senderId: "ou_bob",
          content: "Who can help?",
        })
      );
      await observeStarted;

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
      assert.equal(h.orch.chatStore.getDraft(existingDraft.draftId)?.status, "superseded_by_owner");
      assert.ok(h.cardUpdates.some((u) => u.cardMsgId === "om_card_old" && u.statusText.includes("作废")));
    } finally {
      await h.orch.stop();
      h.kernelStore.close();
    }
  });

  it("supports past-session attach (session/load resume) and scheduled job live re-auth", async () => {
    let chatExists = true;
    const h = makeHarness(
      async (input, runtime) => {
        const res = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: `Resumed ${input.handle.acpSessionId}`,
        });
        if (res.isError) {
          await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "whisper_owner", {
            text: `Scheduled report from ${input.handle.sessionKey}`,
          });
        }
        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
      },
      { chatExists: () => chatExists }
    );

    await h.orch.start();
    try {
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

      const okJob = h.kernelStore.createJob({
        kind: "once",
        targetKey: "oc_watch:main",
        agent: "codex",
        payload: { accountId: "acc_1", chatId: "oc_watch", anchor: "main", prompt: "summarize status" },
        runAtMs: Date.now() - 100,
      });
      const ran = await h.orch.runDueSchedulesOnce();
      assert.equal(ran, 1);
      assert.equal(h.kernelStore.getJob(okJob.jobId)?.status, "completed");
      assert.ok(h.ensuredSessions[1]?.sessionKey.includes(`:occ:`));

      chatExists = false;
      const missingJob = h.kernelStore.createJob({
        kind: "once",
        targetKey: "oc_deleted:main",
        agent: "codex",
        payload: { accountId: "acc_1", chatId: "oc_deleted", anchor: "main", prompt: "ping" },
        runAtMs: Date.now() - 100,
      });
      await h.orch.runDueSchedulesOnce();
      const paused = h.kernelStore.getJob(missingJob.jobId);
      assert.equal(paused?.status, "paused");
      assert.equal(paused?.pausedBy, "system");
      assert.equal(paused?.pauseReason, "chat_unavailable");
      assert.ok(h.ownerCards.some((c) => c.kind === "alert" && c.title.includes(missingJob.jobId)));
    } finally {
      await h.orch.stop();
      h.kernelStore.close();
    }
  });

  it("mid-turn topic inbox: intercepts send_message once with new messages and avoids redundant follow-up turns", async () => {
    let releaseWork!: () => void;
    const workGate = new Promise<void>((r) => {
      releaseWork = r;
    });
    let notifyTurnStarted!: () => void;
    const turnStarted = new Promise<void>((r) => {
      notifyTurnStarted = r;
    });
    let firstSendResultText = "";
    let turnRuns = 0;

    const h = makeHarness(async (input, runtime) => {
      turnRuns += 1;
      notifyTurnStarted();
      await workGate;

      // Agent tries to send outdated reply -> MUST be paused once with both mid-turn supplements
      const r1 = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
        text: "旧版回复（没看到补充）",
      });
      assert.equal(r1.isError, true, "First send_message must pause when unseen mid-turn messages exist");
      firstSendResultText = r1.content.map((c) => c.text ?? "").join("\n");
      assert.match(firstSendResultText, /new_topic_messages_arrived/);
      assert.match(firstSendResultText, /补充1：Tier 2 也要改/);
      assert.match(firstSendResultText, /补充2：单测顺便补齐/);

      // Agent incorporates the supplements and re-sends -> succeeds cleanly!
      const r2 = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
        text: "已吸收两条补充，全部改完发你",
      });
      assert.equal(r2.isError, undefined);
      return { stopReason: "end_turn", assistantText: "done", cancelled: false };
    });

    await h.orch.start();
    try {
      await h.emit(
        makeMsg({
          seq: 1,
          msgId: "om_topic_init",
          chatId: "oc_rd",
          anchor: "t_cr_1",
          senderId: "ou_alice",
          atMe: true,
          content: "帮我修一下这个 MR",
        })
      );
      await turnStarted;

      // Two supplementary messages arrive while turn 1 is still working
      await h.emit(
        makeMsg({
          seq: 2,
          msgId: "om_topic_sup1",
          chatId: "oc_rd",
          anchor: "t_cr_1",
          senderId: "ou_alice",
          atMe: true,
          content: "补充1：Tier 2 也要改",
        })
      );
      await h.emit(
        makeMsg({
          seq: 3,
          msgId: "om_topic_sup2",
          chatId: "oc_rd",
          anchor: "t_cr_1",
          senderId: "ou_bob",
          atMe: true,
          content: "补充2：单测顺便补齐",
        })
      );
      // Wait for coalescer window (interactiveWindowMs=20 in harness) to push both into activeInbox
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(h.sentMessages.length, 0, "Nothing sent yet before workGate releases");

      releaseWork();
      await h.waitForSettledCount(1);
      await new Promise((r) => setTimeout(r, 80));

      assert.equal(turnRuns, 1, "All mid-turn messages absorbed in turn 1 -> 0 redundant extra turns");
      assert.equal(h.settled.length, 1);
      assert.equal(h.sentMessages.length, 1);
      assert.equal(h.sentMessages[0]?.text, "已吸收两条补充，全部改完发你");
    } finally {
      await h.orch.stop();
      h.kernelStore.close();
    }
  });

  it("mid-turn topic inbox: piggybacks unread messages on non-send MCP tools and coalesces post-send burst into 1 follow-up turn", async () => {
    let releaseAfterContext!: () => void;
    const afterContextGate = new Promise<void>((r) => {
      releaseAfterContext = r;
    });
    let releaseTurn1Exit!: () => void;
    const turn1ExitGate = new Promise<void>((r) => {
      releaseTurn1Exit = r;
    });
    let notifyTurn1InWork!: () => void;
    const turn1InWork = new Promise<void>((r) => {
      notifyTurn1InWork = r;
    });
    let notifyTurn1Sent!: () => void;
    const turn1Sent = new Promise<void>((r) => {
      notifyTurn1Sent = r;
    });

    const turnPrompts: string[] = [];
    let turnCount = 0;

    const h = makeHarness(async (input, runtime) => {
      turnCount += 1;
      const promptStr =
        typeof input.prompt === "string"
          ? input.prompt
          : input.prompt.items.map((i) => i.text).join("\n");
      turnPrompts.push(promptStr);

      if (turnCount === 1) {
        notifyTurn1InWork();
        await afterContextGate;

        // Call get_context -> must piggyback the mid-turn message immediately
        const ctxRes = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "get_context", {
          limit: 5,
        });
        const ctxText = ctxRes.content.map((c) => c.text ?? "").join("\n");
        assert.match(ctxText, /本话题新补充消息/);
        assert.match(ctxText, /中途工具补充A/);

        // Since get_context already consumed 补充A, send_message goes straight through!
        const sendRes = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: "第一轮回复（已含补充A）",
        });
        assert.equal(sendRes.isError, undefined);
        notifyTurn1Sent();

        // Wait while 3 post-send messages arrive before turn 1 exits
        await turn1ExitGate;
        return { stopReason: "end_turn", assistantText: "turn1 done", cancelled: false };
      }

      // Turn 2 must receive ALL 3 post-send messages merged into ONE single turn!
      await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
        text: "第二轮一次性处理完3条后续消息",
      });
      return { stopReason: "end_turn", assistantText: "turn2 done", cancelled: false };
    });

    await h.orch.start();
    try {
      await h.emit(
        makeMsg({
          seq: 10,
          msgId: "om_burst_init",
          chatId: "oc_rd",
          anchor: "t_cr_2",
          senderId: "ou_alice",
          atMe: true,
          content: "初始请求",
        })
      );
      await turn1InWork;

      // 1 message arrives before get_context
      await h.emit(
        makeMsg({
          seq: 11,
          msgId: "om_burst_mid",
          chatId: "oc_rd",
          anchor: "t_cr_2",
          senderId: "ou_alice",
          atMe: true,
          content: "中途工具补充A",
        })
      );
      await new Promise((r) => setTimeout(r, 60));
      releaseAfterContext();
      await turn1Sent;

      // 3 messages arrive AFTER send_message while turn 1 is still finishing
      await h.emit(
        makeMsg({
          seq: 12,
          msgId: "om_post_1",
          chatId: "oc_rd",
          anchor: "t_cr_2",
          senderId: "ou_alice",
          atMe: true,
          content: "后续消息1",
        })
      );
      await h.emit(
        makeMsg({
          seq: 13,
          msgId: "om_post_2",
          chatId: "oc_rd",
          anchor: "t_cr_2",
          senderId: "ou_bob",
          atMe: true,
          content: "后续消息2",
        })
      );
      await h.emit(
        makeMsg({
          seq: 14,
          msgId: "om_post_3",
          chatId: "oc_rd",
          anchor: "t_cr_2",
          senderId: "ou_alice",
          atMe: true,
          content: "后续消息3",
        })
      );
      await new Promise((r) => setTimeout(r, 80));
      releaseTurn1Exit();

      await h.waitForSettledCount(2);
      await new Promise((r) => setTimeout(r, 80));

      assert.equal(turnCount, 2, "3 post-send messages must coalesce into 1 single follow-up turn (total 2, not 4)");
      assert.equal(h.settled.length, 2);
      assert.match(turnPrompts[1]!, /后续消息1/);
      assert.match(turnPrompts[1]!, /后续消息2/);
      assert.match(turnPrompts[1]!, /后续消息3/);
    } finally {
      await h.orch.stop();
      h.kernelStore.close();
    }
  });
});
