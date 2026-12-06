import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { KernelStore, SessionRuntime, type AcpBackend } from "../src/kernel/index.js";
import {
  ChatProxyOrchestrator,
  PolicyEngine,
  type ChannelGatewayPort,
  type ForwardMessagesRequest,
  type GatewayEvent,
  type InboundMessageEvent,
  type OutboundMessage,
  type TurnSummary,
} from "../src/presets/chat-proxy/index.js";

describe("v0.4.1 Chat Proxy: @mentions, list_chat_members, owner-only search_directory & forward_message", () => {
  it("wires mentions, member lookup, owner-only directory search, and forwarding end-to-end while blocking non-owners", async () => {
    const sentMessages: OutboundMessage[] = [];
    const forwardedRequests: ForwardMessagesRequest[] = [];
    const listedChats: Array<{ chatId: string; query?: string }> = [];
    const searchedQueries: string[] = [];
    let emit!: (ev: GatewayEvent) => Promise<void>;

    const gateway: ChannelGatewayPort = {
      provider: "mock-lark",
      async start(cb) {
        emit = async (ev) => {
          await cb(ev);
        };
      },
      async stop() {},
      async sendMessage(msg) {
        sentMessages.push(msg);
        return { delivered: true, msgId: `out_${sentMessages.length}` };
      },
      async listChatMembers(chatId, query) {
        listedChats.push({ chatId, query });
        return [
          { userId: "u_alice", name: "Alice" },
          { userId: "u_bob", name: "Bob" },
        ];
      },
      async searchDirectory(query) {
        searchedQueries.push(query);
        return [
          { kind: "user", id: "u_charlie", name: "Charlie", summary: "Engineering" },
          { kind: "group", id: "chat_ops", name: "Ops Group" },
        ];
      },
      async forwardMessages(req) {
        forwardedRequests.push(req);
        return {
          delivered: true,
          targetChatId: req.targetChatId ?? "chat_dm_charlie",
          msgIds: ["fwd_1"],
        };
      },
    };

    const observedToolsByTurn: string[][] = [];
    const endpointsBySession = new Map<string, { baseUrl: string; token: string }>();
    const store = new KernelStore(":memory:");
    let runtime!: SessionRuntime;

    const acp: AcpBackend = {
      async ensureSession(args) {
        endpointsBySession.set(args.sessionUuid, {
          baseUrl: args.mcpEndpoint.url,
          token: args.mcpEndpoint.token,
        });
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: `acp_${args.session.agent}_${args.sessionUuid.slice(0, 6)}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        const ep = endpointsBySession.get(input.handle.sessionUuid)!;
        const listResp = await fetch(`${ep.baseUrl}/tools`, {
          headers: { Authorization: `Bearer ${ep.token}` },
        });
        const listJson = (await listResp.json()) as { tools: Array<{ name: string }> };
        const toolNames = listJson.tools.map((t) => t.name).sort();
        observedToolsByTurn.push(toolNames);

        // Call list_chat_members via MCP Hub
        const memRes = await runtime.mcpHub.invokeTool(
          input.handle.sessionUuid,
          "list_chat_members",
          { query: "Alice" }
        );
        assert.equal(memRes.isError, undefined);
        assert.ok(memRes.content[0]?.text?.includes("u_alice"));

        if (toolNames.includes("search_directory")) {
          // Owner turn: search directory & forward message
          const dirRes = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "search_directory",
            { query: "Charlie" }
          );
          assert.equal(dirRes.isError, undefined);
          assert.ok(dirRes.content[0]?.text?.includes("u_charlie"));

          const fwdRes = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "forward_message",
            {
              message_ids: ["m_101", "m_102"],
              target_user_id: "u_charlie",
              merge: true,
            }
          );
          assert.equal(fwdRes.isError, undefined);
          assert.ok(fwdRes.content[0]?.text?.includes("fwd_1"));
        }

        // Send reply with real @mention
        const sendRes = await runtime.mcpHub.invokeTool(
          input.handle.sessionUuid,
          "send_message",
          {
            text: "Hi @Alice, done!",
            mentions: [{ user_id: "u_alice", name: "Alice" }],
          }
        );
        assert.equal(sendRes.isError, undefined);
        return { stopReason: "end_turn", assistantText: "done", cancelled: false };
      },
      async shutdown() {},
    };

    const policy = new PolicyEngine({
      ownerIds: ["u_owner"],
      modeDefaults: {
        interactive: {
          agent: "dev",
          profile: "collab_ro",
          stealth: false,
          requireReply: true,
          ports: ["direct_reply"],
          memoryScopes: ["shared"],
        },
      },
      rules: [
        {
          name: "owner_group_cmd",
          who: ["owner"],
          where: ["*"],
          trigger: "command:/o",
          mode: "interactive",
          agent: "dev",
          profile: "owner",
          ports: ["direct_reply", "whisper_owner"],
        },
        {
          name: "peer_group_mention",
          who: ["*"],
          where: ["chat_team"],
          trigger: "mention_only",
          mode: "interactive",
          agent: "dev",
          profile: "collab_ro",
          ports: ["direct_reply"],
        },
      ],
    });

    runtime = new SessionRuntime({ store, acp });
    const completed: TurnSummary[] = [];
    const orchestrator = new ChatProxyOrchestrator({
      runtime,
      gateway,
      policy,
      coalescerConfig: { interactiveWindowMs: 10 },
      onTurnSettled: (s) => completed.push(s),
    });

    await orchestrator.start();

    try {
      // 1. Owner turn in group via /o command
      const ownerEvent: InboundMessageEvent = {
        type: "message.received",
        seq: 1,
        traceId: "tr_owner_1",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_101",
          chatId: "chat_team",
          chatType: "group",
          scope: "chat",
          anchor: "main",
          msgType: "text",
          content: "/o 转发给 Charlie 并 @Alice",
        },
        sender: {
          id: "u_owner",
          name: "Owner",
          isSelfAccount: true,
          isBot: false,
          isExternal: false,
        },
        conversation: { name: "Team", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      };
      await emit(ownerEvent);

      for (let i = 0; i < 60 && completed.length < 1; i++) {
        await new Promise((r) => setTimeout(r, 25));
      }
      assert.equal(completed.length, 1);
      assert.equal(completed[0]?.disposition, "answered");

      assert.ok(observedToolsByTurn[0]?.includes("list_chat_members"));
      assert.ok(observedToolsByTurn[0]?.includes("search_directory"));
      assert.ok(observedToolsByTurn[0]?.includes("forward_message"));
      assert.ok(observedToolsByTurn[0]?.includes("send_message"));

      assert.equal(searchedQueries[0], "Charlie");
      assert.equal(forwardedRequests.length, 1);
      assert.deepEqual(forwardedRequests[0]?.messageIds, ["m_101", "m_102"]);
      assert.equal(forwardedRequests[0]?.targetUserId, "u_charlie");
      assert.equal(forwardedRequests[0]?.merge, true);

      assert.equal(sentMessages.length, 1);
      assert.deepEqual(sentMessages[0]?.mentions, [{ userId: "u_alice", name: "Alice" }]);

      // 2. Peer turn in group via @mention -> MUST NOT expose search_directory or forward_message
      const peerEvent: InboundMessageEvent = {
        type: "message.received",
        seq: 2,
        traceId: "tr_peer_1",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_201",
          chatId: "chat_team",
          chatType: "group",
          scope: "chat",
          anchor: "main",
          msgType: "text",
          content: "@me 帮我叫一下 Alice",
        },
        sender: {
          id: "u_bob",
          name: "Bob",
          isSelfAccount: false,
          isBot: false,
          isExternal: false,
        },
        conversation: { name: "Team", isExternal: false, isSelfChat: false },
        flags: { atMe: true, isGatewayEcho: false },
      };
      await emit(peerEvent);

      for (let i = 0; i < 60 && completed.length < 2; i++) {
        await new Promise((r) => setTimeout(r, 25));
      }
      assert.equal(completed.length, 2);
      assert.equal(completed[1]?.disposition, "answered");

      assert.ok(observedToolsByTurn[1]?.includes("list_chat_members"));
      assert.ok(observedToolsByTurn[1]?.includes("send_message"));
      assert.equal(observedToolsByTurn[1]?.includes("search_directory"), false);
      assert.equal(observedToolsByTurn[1]?.includes("forward_message"), false);
      assert.equal(forwardedRequests.length, 1);
      assert.equal(sentMessages.length, 2);
      assert.deepEqual(sentMessages[1]?.mentions, [{ userId: "u_alice", name: "Alice" }]);
      assert.deepEqual(listedChats, [
        { chatId: "chat_team", query: "Alice" },
        { chatId: "chat_team", query: "Alice" },
      ]);
    } finally {
      await orchestrator.stop();
      store.close();
    }
  });

  it("supports allowPeerDirectoryAndForward and rule-level replyDelayMs (OwnerYield cancel + /g instant override)", async () => {
    const store = new KernelStore(":memory:");
    const observedTools: string[][] = [];
    const sentTexts: string[] = [];
    const endpointsBySession = new Map<string, { baseUrl: string; token: string }>();
    let runtime!: SessionRuntime;

    const acp: AcpBackend = {
      async ensureSession(args) {
        if (args.mcpEndpoint) {
          endpointsBySession.set(args.sessionUuid, {
            baseUrl: args.mcpEndpoint.url,
            token: args.mcpEndpoint.token,
          });
        }
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: `acp_${args.sessionUuid.slice(0, 8)}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        const ep = endpointsBySession.get(input.handle.sessionUuid)!;
        const listResp = await fetch(`${ep.baseUrl}/tools`, {
          headers: { Authorization: `Bearer ${ep.token}` },
        });
        const listJson = (await listResp.json()) as { tools: Array<{ name: string }> };
        observedTools.push(listJson.tools.map((t) => t.name).sort());
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: `auto:${input.session.agent}`,
        });
        return { stopReason: "end_turn", assistantText: "done", cancelled: false };
      },
      async shutdown() {},
    };

    let emit!: (e: GatewayEvent) => Promise<void>;
    const gateway: ChannelGatewayPort = {
      provider: "mock-lark",
      async start(onEvent) {
        emit = async (ev) => {
          await onEvent(ev);
        };
      },
      async stop() {},
      async sendMessage(args) {
        sentTexts.push(args.text);
        return { delivered: true, msgId: `sent_${sentTexts.length}` };
      },
      async searchDirectory() {
        return [{ kind: "user", id: "u_a", name: "Alice" }];
      },
      async forwardMessages() {
        return { delivered: true, forwardedCount: 1 };
      },
    };

    const policy = new PolicyEngine({
      ownerIds: ["u_owner"],
      principals: { trusted: ["u_grace"] },
      modeDefaults: {
        interactive: {
          agent: "agy",
          profile: "collab_ro",
          stealth: false,
          requireReply: true,
          ports: ["direct_reply"],
          memoryScopes: ["shared"],
        },
      },
      rules: [
        {
          name: "grace_dm_instant_g",
          who: ["@trusted"],
          where: ["dm"],
          trigger: "command:/g",
          mode: "interactive",
          agent: "agy",
          profile: "collab_ro",
          ports: ["direct_reply"],
        },
        {
          name: "grace_dm_delayed",
          who: ["@trusted"],
          where: ["dm"],
          trigger: "any",
          mode: "interactive",
          agent: "agy",
          profile: "collab_ro",
          ports: ["direct_reply"],
          replyDelayMs: 250,
        },
      ],
    });

    runtime = new SessionRuntime({ store, acp });
    const completed: TurnSummary[] = [];
    const orchestrator = new ChatProxyOrchestrator({
      runtime,
      gateway,
      policy,
      allowPeerDirectoryAndForward: true,
      coalescerConfig: { interactiveWindowMs: 10 },
      onTurnSettled: (s) => completed.push(s),
    });
    await orchestrator.start();

    const makeDm = (seq: number, msgId: string, content: string, isOwner = false): InboundMessageEvent => ({
      type: "message.received",
      seq,
      traceId: `tr_${seq}`,
      source: "live",
      accountId: "acc1",
      eventTimeMs: Date.now(),
      message: {
        msgId,
        chatId: "dm_grace",
        chatType: "p2p",
        scope: "chat",
        anchor: "main",
        msgType: "text",
        content,
      },
      sender: {
        id: isOwner ? "u_owner" : "u_grace",
        name: isOwner ? "KK" : "Grace",
        isSelfAccount: isOwner,
        isBot: false,
        isExternal: false,
      },
      conversation: { name: "Grace", isExternal: false, isSelfChat: false },
      flags: { atMe: false, isGatewayEcho: false },
    });

    try {
      // 1. Grace sends 2 messages -> delayed, NOT dispatched yet; Owner replies -> cancelled!
      await emit(makeDm(1, "m1", "KK 在吗"));
      await emit(makeDm(2, "m2", "帮看个问题"));
      assert.equal(sentTexts.length, 0);
      await emit(makeDm(3, "m3", "在的，我来看", true)); // OwnerYield!
      await orchestrator.runDueSchedulesOnce(Date.now() + 10_000);
      assert.equal(sentTexts.length, 0);

      // 2. Grace sends a fresh message and Owner does NOT reply -> fires after delay with search_directory & forward_message!
      await emit(makeDm(4, "m4", "另一个问题帮看下"));
      assert.equal(sentTexts.length, 0);
      await orchestrator.runDueSchedulesOnce(Date.now() + 10_000);
      assert.equal(sentTexts.length, 1);
      assert.ok(observedTools[0]?.includes("search_directory"));
      assert.ok(observedTools[0]?.includes("forward_message"));

      // 3. Grace sends normal message then immediately /g -> instant trigger cancels pending delay (only 1 reply!)
      await emit(makeDm(5, "m5", "先说个背景"));
      await emit(makeDm(6, "m6", "/g 立刻帮查一下"));
      for (let i = 0; i < 40 && completed.length < 2; i++) {
        await new Promise((r) => setTimeout(r, 20));
      }
      assert.equal(sentTexts.length, 2);
      await orchestrator.runDueSchedulesOnce(Date.now() + 10_000);
      assert.equal(sentTexts.length, 2);
    } finally {
      await orchestrator.stop();
      store.close();
    }
  });
});
