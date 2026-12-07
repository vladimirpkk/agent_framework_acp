import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { KernelStore, SessionRuntime, type AcpBackend } from "../src/kernel/index.js";
import {
  buildChatSessionTools,
  ChatProxyOrchestrator,
  containsMarkdownSyntax,
  PolicyEngine,
  resolveOutboundFormat,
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

  it("enforces topicPresenceThreadsOnly, keeps thread active after /g correction, and clears topicPresence on plain OwnerYield", async () => {
    const store = new KernelStore(":memory:");
    const sentTexts: string[] = [];
    let runtime!: SessionRuntime;

    const acp: AcpBackend = {
      async ensureSession(args) {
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
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: `reply_${sentTexts.length + 1}`,
        });
        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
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
        return { delivered: true, msgId: `out_${sentTexts.length}` };
      },
    };

    const policy = new PolicyEngine({
      ownerIds: ["u_owner"],
      scopes: { rd: ["g_rd"] },
      modeDefaults: {
        interactive: {
          agent: "agy",
          profile: "collab_ro",
          stealth: false,
          requireReply: false,
          ports: ["direct_reply", "silent"],
          memoryScopes: ["shared"],
        },
      },
      rules: [
        {
          name: "owner_g",
          who: ["owner"],
          where: ["*"],
          trigger: "command:/g",
          mode: "interactive",
          agent: "agy",
          profile: "owner",
          ports: ["direct_reply"],
        },
        {
          name: "rd_mention_only",
          who: ["*"],
          where: ["#rd"],
          trigger: "mention_only",
          mode: "interactive",
          agent: "agy",
          profile: "collab_ro",
          requireReply: false,
          ports: ["direct_reply", "silent"],
        },
      ],
    });

    runtime = new SessionRuntime({ store, acp });
    const completed: TurnSummary[] = [];
    const orchestrator = new ChatProxyOrchestrator({
      runtime,
      gateway,
      policy,
      topicPresenceThreadsOnly: true,
      coalescerConfig: { interactiveWindowMs: 10 },
      onTurnSettled: (s) => completed.push(s),
    });
    await orchestrator.start();

    const makeGroupMsg = (
      seq: number,
      anchor: string,
      content: string,
      opts: { isOwner?: boolean; atMe?: boolean } = {}
    ): InboundMessageEvent => ({
      type: "message.received",
      seq,
      traceId: `tr_${seq}`,
      source: "live",
      accountId: "acc1",
      eventTimeMs: Date.now(),
      message: {
        msgId: `m_${seq}`,
        chatId: "g_rd",
        chatType: "group",
        scope: anchor === "main" ? "chat" : "topic",
        anchor,
        msgType: "text",
        content,
      },
      sender: {
        id: opts.isOwner ? "u_owner" : "u_peer",
        name: opts.isOwner ? "KK" : "Nick",
        isSelfAccount: Boolean(opts.isOwner),
        isBot: false,
        isExternal: false,
      },
      conversation: { name: "COPA RD", isExternal: false, isSelfChat: false },
      flags: { atMe: Boolean(opts.atMe), isGatewayEcho: false },
    });

    const waitTurns = async (expected: number) => {
      for (let i = 0; i < 40 && completed.length < expected; i++) {
        await new Promise((r) => setTimeout(r, 20));
      }
    };

    try {
      // 1. Main lobby @mention replies, but MUST NOT set topicPresence on anchor="main"
      await emit(makeGroupMsg(1, "main", "@KK 查下", { atMe: true }));
      await waitTurns(1);
      assert.equal(sentTexts.length, 1);
      assert.equal(orchestrator.chatStore.hasTopicPresence("acc1", "g_rd", "main"), false);

      // 2. Sub-thread @mention activates topicPresence on thread "t_100"
      await emit(makeGroupMsg(2, "t_100", "@KK 帮查个 bug", { atMe: true }));
      await waitTurns(2);
      assert.equal(sentTexts.length, 2);
      assert.equal(orchestrator.chatStore.hasTopicPresence("acc1", "g_rd", "t_100"), true);

      // 3. Owner corrects AI via /g in "t_100" -> replies AND keeps topicPresence active!
      await emit(makeGroupMsg(3, "t_100", "/g 漏测了空值 case，补一下", { isOwner: true }));
      await waitTurns(3);
      assert.equal(sentTexts.length, 3);
      assert.equal(orchestrator.chatStore.hasTopicPresence("acc1", "g_rd", "t_100"), true);

      // 4. Reviewer replies in "t_100" WITHOUT @KK -> STILL activates automatically!
      await emit(makeGroupMsg(4, "t_100", "LGTM，补完可合", { atMe: false }));
      await waitTurns(4);
      assert.equal(sentTexts.length, 4);

      // 5. Owner speaks PLAIN text (no /g) -> triggers OwnerYield and clears topicPresence!
      await emit(makeGroupMsg(5, "t_100", "好的，我来亲自跟进", { isOwner: true }));
      assert.equal(orchestrator.chatStore.hasTopicPresence("acc1", "g_rd", "t_100"), false);

      // 6. Reviewer sends unmentioned follow-up -> IGNORED because Owner took over!
      await emit(makeGroupMsg(6, "t_100", "收到", { atMe: false }));
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(sentTexts.length, 4);

      // 7. Stale 7-day-old catchup message with @KK -> MUST be dropped as stale_catchup (0 replies!)
      const staleCatchup = makeGroupMsg(7, "t_old", "@KK 7天前的旧消息", { atMe: true });
      staleCatchup.source = "catchup";
      staleCatchup.eventTimeMs = Date.now() - 7 * 24 * 60 * 60 * 1000;
      await emit(staleCatchup);
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(sentTexts.length, 4);
    } finally {
      await orchestrator.stop();
      store.close();
    }
  });

  it("auto-detects markdown when format is omitted while respecting explicit format overrides", async () => {
    assert.equal(containsMarkdownSyntax("收到，稍等我查一下，2-3 分钟后同步。"), false);
    assert.equal(containsMarkdownSyntax("v1.0 已发布，2 * 3 = 6"), false);
    assert.equal(containsMarkdownSyntax("根因是发生了**幻觉错拼**"), true);
    assert.equal(containsMarkdownSyntax("排查了 `search-local.cjs` 脚本"), true);
    assert.equal(containsMarkdownSyntax("1. **为什么失败？**\n   - 原因 A"), true);
    assert.equal(containsMarkdownSyntax("参考 [文档](https://example.com/doc)"), true);
    assert.equal(containsMarkdownSyntax("```ts\nconst x = 1;\n```"), true);

    assert.equal(resolveOutboundFormat("收到，稍等"), "text");
    assert.equal(resolveOutboundFormat("根因是**错拼**"), "markdown");
    assert.equal(resolveOutboundFormat("根因是**错拼**", "text"), "text");
    assert.equal(resolveOutboundFormat("收到，稍等", "markdown"), "markdown");

    const receivedFormats: Array<OutboundMessage["format"]> = [];
    const tools = buildChatSessionTools({
      grant: {
        verdict: "allow",
        ruleName: "test",
        executionMode: "interactive",
        lane: "interactive",
        agent: "mock",
        profile: "default",
        policyRevision: "rev1",
        stealth: false,
        requireReply: false,
        allowedOutputPorts: ["direct_reply"],
        memoryScopes: [],
        browser: "none",
        activateTopicOnly: false,
      },
      onSendMessage: async (args) => {
        receivedFormats.push(args.format);
        return { ok: true, msgId: "m1" };
      },
      onSubmitDraft: async () => ({ ok: true, draftId: "d1" }),
      onWhisperOwner: async () => ({ ok: true }),
    });

    const sendTool = tools.find((t) => t.definition.name === "send_message")!;
    const toolCtx = {
      sessionKey: "s1",
      sessionUuid: "u1",
      traceId: "t1",
      agent: "mock",
      signal: new AbortController().signal,
    };
    await sendTool.handler({ text: "1. **结论**\n   - 已定位 `bug`" }, toolCtx);
    await sendTool.handler({ text: "plain", format: "text" }, toolCtx);
    await sendTool.handler({ text: "plain", format: "markdown" }, toolCtx);

    assert.deepEqual(receivedFormats, [undefined, "text", "markdown"]);
    assert.equal(resolveOutboundFormat("1. **结论**\n   - 已定位 `bug`", receivedFormats[0]), "markdown");
  });

  it("supports allowlisted cross-chat CR topic creation for Owner, blocks unallowlisted/non-owner targets, and auto-activates topicPresence", async () => {
    const sentMessages: OutboundMessage[] = [];
    const listedChats: string[] = [];
    let emit!: (ev: GatewayEvent) => Promise<void>;

    const gateway: ChannelGatewayPort = {
      provider: "mock-lark",
      async start(cb) {
        emit = async (ev) => {
          await cb(ev);
        };
      },
      async stop() {},
      async getChatMeta(chatId) {
        return {
          exists: true,
          chatId,
          chatType: "group",
          name: chatId,
          isExternal: chatId === "chat_ext_allowlisted",
          isSelfChat: false,
        };
      },
      async sendMessage(msg) {
        sentMessages.push(msg);
        return { delivered: true, msgId: `cr_msg_${sentMessages.length}` };
      },
      async listChatMembers(chatId) {
        listedChats.push(chatId);
        return chatId === "chat_cr"
          ? [
              { userId: "u_rev1", name: "Reviewer1" },
              { userId: "u_rev2", name: "Reviewer2" },
            ]
          : [{ userId: "u_owner", name: "Owner" }];
      },
    };

    const store = new KernelStore(":memory:");
    let runtime!: SessionRuntime;
    let turnCount = 0;

    const acp: AcpBackend = {
      async ensureSession(args) {
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: `acp_${args.sessionUuid.slice(0, 6)}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        turnCount += 1;
        if (turnCount === 1) {
          // Owner self-chat: list members in allowlisted CR group & open new CR topic
          const memRes = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "list_chat_members",
            { chat_id: "chat_cr" }
          );
          assert.equal(memRes.isError, undefined);
          assert.ok(memRes.content[0]?.text?.includes("u_rev1"));

          // Unallowlisted cross-chat target MUST be denied
          const deniedRes = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "send_message",
            { target_chat_id: "chat_random", text: "should fail" }
          );
          assert.equal(deniedRes.isError, true);
          assert.ok(deniedRes.content[0]?.text?.includes("cross_chat_target_not_allowed"));

          // External group even if allowlisted MUST be denied
          const extDenied = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "send_message",
            { target_chat_id: "chat_ext_allowlisted", text: "should fail external" }
          );
          assert.equal(extDenied.isError, true);
          assert.ok(extDenied.content[0]?.text?.includes("cross_chat_external_target_denied"));

          // Allowlisted internal CR group MUST succeed as plain top-level topic & auto-activate topicPresence
          const okRes = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "send_message",
            {
              target_chat_id: "chat_cr",
              reply_mode: "plain",
              text: "请 @Reviewer1 深度 CR: https://code.example.com/mr/42",
              mentions: [{ user_id: "u_rev1", name: "Reviewer1" }],
            }
          );
          assert.equal(okRes.isError, undefined);
          return { stopReason: "end_turn", assistantText: "posted CR", cancelled: false };
        }

        if (turnCount === 2) {
          // Non-owner reviewer replies in the newly created CR topic WITHOUT @mentioning Owner -> woke automatically!
          // Non-owner MUST NOT be able to cross-post to another chat
          const peerCross = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "send_message",
            { target_chat_id: "chat_owner_self", text: "nope" }
          );
          assert.equal(peerCross.isError, true);
          assert.ok(peerCross.content[0]?.text?.includes("cross_chat_target_not_allowed"));

          const replyRes = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "send_message",
            { text: "收到 CR 意见，马上改" }
          );
          assert.equal(replyRes.isError, undefined);
          return { stopReason: "end_turn", assistantText: "replied in topic", cancelled: false };
        }

        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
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
          requireReply: false,
          ports: ["direct_reply"],
          memoryScopes: ["shared"],
        },
      },
      rules: [
        {
          name: "owner_self",
          who: ["owner"],
          where: ["self"],
          trigger: "any",
          mode: "interactive",
          agent: "dev",
          profile: "owner",
          ports: ["direct_reply"],
        },
        {
          name: "cr_group_mention_only",
          who: ["*"],
          where: ["chat_cr"],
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
      allowedCrossChatTargetIds: ["chat_cr", "chat_ext_allowlisted"],
      topicPresenceThreadsOnly: true,
      coalescerConfig: { interactiveWindowMs: 10 },
      onTurnSettled: (s) => completed.push(s),
    });

    await orchestrator.start();
    try {
      // 1. Owner asks from self-chat to open CR topic in chat_cr
      await emit({
        type: "message.received",
        seq: 1,
        traceId: "tr_cross_1",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_self_1",
          chatId: "chat_owner_self",
          chatType: "p2p",
          scope: "chat",
          anchor: "main",
          msgType: "text",
          content: "帮我去研发群开个 CR 话题",
        },
        sender: { id: "u_owner", name: "Owner", isSelfAccount: true, isBot: false, isExternal: false },
        conversation: { name: "Self", isExternal: false, isSelfChat: true },
        flags: { atMe: false, isGatewayEcho: false },
      });

      const waitUntil = async (fn: () => boolean) => {
        for (let i = 0; i < 100; i++) {
          if (fn()) return;
          await new Promise((r) => setTimeout(r, 15));
        }
        throw new Error("Timed out");
      };
      await waitUntil(() => completed.length >= 1);

      assert.deepEqual(listedChats, ["chat_cr"]);
      assert.equal(sentMessages.length, 1);
      assert.equal(sentMessages[0]!.chatId, "chat_cr");
      assert.equal(sentMessages[0]!.replyMode, "plain");
      assert.equal(sentMessages[0]!.anchor, "main");
      assert.equal(sentMessages[0]!.quoteId, undefined);
      assert.equal(
        orchestrator.chatStore.hasTopicPresence("acc1", "chat_cr", "cr_msg_1"),
        true,
        "topicPresence must be auto-activated on newly created cross-chat CR topic"
      );

      // 2. Reviewer replies inside that new CR topic WITHOUT @mentioning Owner -> MUST wake automatically!
      await emit({
        type: "message.received",
        seq: 2,
        traceId: "tr_cross_2",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_rev_reply_1",
          chatId: "chat_cr",
          chatType: "group",
          scope: "topic",
          anchor: "cr_msg_1",
          rootId: "cr_msg_1",
          msgType: "text",
          content: "第 30 行可以加个空值判断",
        },
        sender: { id: "u_rev1", name: "Reviewer1", isSelfAccount: false, isBot: false, isExternal: false },
        conversation: { name: "CR Group", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      });
      await waitUntil(() => completed.length >= 2);
      assert.equal(turnCount, 2);
      assert.equal(sentMessages.length, 2);
      assert.equal(sentMessages[1]!.chatId, "chat_cr");
      assert.equal(sentMessages[1]!.anchor, "cr_msg_1");
    } finally {
      await orchestrator.stop();
      store.close();
    }
  });

  it("lets owner self-@mention continue work inside a topic without triggering OwnerYield, while plain owner speech still yields", async () => {
    const sentMessages: OutboundMessage[] = [];
    const seenAgents: string[] = [];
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
    };

    const store = new KernelStore(":memory:");
    let runtime!: SessionRuntime;
    const acp: AcpBackend = {
      async ensureSession(args) {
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
        seenAgents.push(input.handle.workerId);
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: `reply from ${input.handle.workerId}`,
        });
        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
      },
      async shutdown() {},
    };

    const policy = new PolicyEngine({
      ownerIds: ["u_owner"],
      modeDefaults: {
        interactive: {
          agent: "agy",
          profile: "collab_ro",
          stealth: false,
          requireReply: false,
          ports: ["direct_reply"],
          memoryScopes: ["shared"],
        },
      },
      rules: [
        {
          name: "owner_cmd_codex",
          who: ["owner"],
          where: ["*"],
          trigger: "command:/o",
          mode: "interactive",
          agent: "codex",
          profile: "owner",
          ports: ["direct_reply"],
        },
        {
          name: "owner_self_mention",
          who: ["owner"],
          where: ["group", "topic_group"],
          trigger: "mention",
          mode: "interactive",
          agent: "agy",
          profile: "owner",
          ports: ["direct_reply"],
        },
        {
          name: "group_mention_only",
          who: ["*"],
          where: ["chat_rd"],
          trigger: "mention_only",
          mode: "interactive",
          agent: "agy",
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
      topicPresenceThreadsOnly: true,
      coalescerConfig: { interactiveWindowMs: 10 },
      onTurnSettled: (s) => completed.push(s),
    });

    await orchestrator.start();
    try {
      const waitUntil = async (fn: () => boolean) => {
        for (let i = 0; i < 100; i++) {
          if (fn()) return;
          await new Promise((r) => setTimeout(r, 15));
        }
        throw new Error("Timed out waiting for condition");
      };

      // Pre-activate topicPresence on topic_77
      orchestrator.chatStore.setTopicPresence("acc1", "chat_rd", "topic_77", true);

      // 1. Owner @mentions themselves in topic_77 -> MUST NOT OwnerYield, MUST keep topicPresence, runs agy!
      await emit({
        type: "message.received",
        seq: 1,
        traceId: "tr_self_at_1",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_1",
          chatId: "chat_rd",
          chatType: "group",
          scope: "topic",
          anchor: "topic_77",
          rootId: "topic_77",
          msgType: "text",
          content: "@Owner 继续按这个方案改一下",
        },
        sender: { id: "u_owner", name: "Owner", isSelfAccount: true, isBot: false, isExternal: false },
        conversation: { name: "RD Group", isExternal: false, isSelfChat: false },
        flags: { atMe: true, isGatewayEcho: false },
      });
      await waitUntil(() => completed.length >= 1);
      assert.deepEqual(seenAgents, ["agy"]);
      assert.equal(orchestrator.chatStore.hasTopicPresence("acc1", "chat_rd", "topic_77"), true);

      // 2. Owner @mentions themselves with /o -> routes to codex without OwnerYield!
      await emit({
        type: "message.received",
        seq: 2,
        traceId: "tr_self_at_2",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_2",
          chatId: "chat_rd",
          chatType: "group",
          scope: "topic",
          anchor: "topic_77",
          rootId: "topic_77",
          msgType: "text",
          content: "@Owner /o 用 codex 复核单测",
        },
        sender: { id: "u_owner", name: "Owner", isSelfAccount: true, isBot: false, isExternal: false },
        conversation: { name: "RD Group", isExternal: false, isSelfChat: false },
        flags: { atMe: true, isGatewayEcho: false },
      });
      await waitUntil(() => completed.length >= 2);
      assert.deepEqual(seenAgents, ["agy", "codex"]);
      assert.equal(orchestrator.chatStore.hasTopicPresence("acc1", "chat_rd", "topic_77"), true);

      // 3. Owner speaks normally WITHOUT @self and WITHOUT /g or /o -> MUST OwnerYield and clear topicPresence!
      await emit({
        type: "message.received",
        seq: 3,
        traceId: "tr_owner_plain_3",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_3",
          chatId: "chat_rd",
          chatType: "group",
          scope: "topic",
          anchor: "topic_77",
          rootId: "topic_77",
          msgType: "text",
          content: "我来自己接手看下",
        },
        sender: { id: "u_owner", name: "Owner", isSelfAccount: true, isBot: false, isExternal: false },
        conversation: { name: "RD Group", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      });
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(completed.length, 2, "Plain owner speech must not trigger a new turn");
      assert.equal(
        orchestrator.chatStore.hasTopicPresence("acc1", "chat_rd", "topic_77"),
        false,
        "Plain owner speech must trigger OwnerYield and clear topicPresence"
      );
    } finally {
      await orchestrator.stop();
      store.close();
    }
  });

  it("allows in-flight delivery after unrelated policy hot-reload while still blocking genuine permission revocations", async () => {
    const sentMessages: OutboundMessage[] = [];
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
    };

    const basePolicyConfig = {
      ownerIds: ["u_owner"],
      modeDefaults: {
        interactive: {
          agent: "agy",
          profile: "collab_ro",
          stealth: false,
          requireReply: false,
          ports: ["direct_reply" as const],
          memoryScopes: ["shared" as const],
        },
      },
      rules: [
        {
          name: "rd_group_cmd",
          who: ["*"],
          where: ["chat_rd"],
          trigger: "command:/g" as const,
          mode: "interactive" as const,
          agent: "agy",
          profile: "collab_ro",
          ports: ["direct_reply" as const],
        },
      ],
    };

    const policy = new PolicyEngine(basePolicyConfig);
    const store = new KernelStore(":memory:");
    let runtime!: SessionRuntime;
    let turnIndex = 0;

    const acp: AcpBackend = {
      async ensureSession(args) {
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: `acp_${args.sessionUuid.slice(0, 6)}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        turnIndex += 1;
        if (turnIndex === 1) {
          // Simulate mid-turn hot-reload adding an UNRELATED rule -> revision changes, chat_rd still allowed!
          policy.updateConfig({
            ...basePolicyConfig,
            rules: [
              ...basePolicyConfig.rules,
              {
                name: "unrelated_owner_rule",
                who: ["owner"],
                where: ["group"],
                trigger: "mention",
                mode: "interactive",
                agent: "agy",
                profile: "owner",
                ports: ["direct_reply"],
              },
            ],
          });
          const res = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
            text: "root cause report delivered after unrelated hot-reload",
          });
          assert.equal(res.isError, undefined, "Unrelated hot-reload must NOT block in-flight delivery");
          return { stopReason: "end_turn", assistantText: "delivered", cancelled: false };
        }

        // Turn 2: Simulate mid-turn hot-reload REVOKING chat_rd -> MUST fail closed!
        policy.updateConfig({
          ...basePolicyConfig,
          rules: [
            {
              name: "deny_rd_group",
              who: ["*"],
              where: ["chat_rd"],
              trigger: "any",
              mode: "deny",
              agent: "agy",
              profile: "collab_ro",
              ports: ["silent"],
            },
          ],
        });
        const blocked = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: "must be blocked after revoke",
        });
        assert.equal(blocked.isError, true, "Revoked policy must fail closed before delivery");
        assert.match(blocked.content[0]?.text ?? "", /policy_revoked_before_delivery/);
        return { stopReason: "end_turn", assistantText: "blocked", cancelled: false };
      },
      async shutdown() {},
    };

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
      const waitUntil = async (fn: () => boolean) => {
        for (let i = 0; i < 100; i++) {
          if (fn()) return;
          await new Promise((r) => setTimeout(r, 15));
        }
        throw new Error("Timed out");
      };

      await emit({
        type: "message.received",
        seq: 1,
        traceId: "tr_hotreload_1",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_hr_1",
          chatId: "chat_rd",
          chatType: "group",
          scope: "topic",
          anchor: "t_hr_1",
          rootId: "t_hr_1",
          msgType: "text",
          content: "/g 看下这个问题",
        },
        sender: { id: "u_colleague", name: "Colleague", isSelfAccount: false, isBot: false, isExternal: false },
        conversation: { name: "RD", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      });
      await waitUntil(() => completed.length >= 1);
      assert.equal(sentMessages.length, 1);

      // Reset policy to allow chat_rd again for Turn 2
      policy.updateConfig(basePolicyConfig);
      await emit({
        type: "message.received",
        seq: 2,
        traceId: "tr_hotreload_2",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_hr_2",
          chatId: "chat_rd",
          chatType: "group",
          scope: "topic",
          anchor: "t_hr_2",
          rootId: "t_hr_2",
          msgType: "text",
          content: "/g 再查一下",
        },
        sender: { id: "u_colleague", name: "Colleague", isSelfAccount: false, isBot: false, isExternal: false },
        conversation: { name: "RD", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      });
      await waitUntil(() => completed.length >= 2);
      assert.equal(sentMessages.length, 1, "Revoked turn must not have sent any message");
    } finally {
      await orchestrator.stop();
      store.close();
    }
  });
});
