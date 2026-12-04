import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  AdminHttpServer,
  KernelStore,
  redactSecrets,
  SessionRuntime,
  type AcpBackend,
} from "../src/kernel/index.js";
import {
  ChatProxyOrchestrator,
  createChatProxyAdminRoutes,
  PolicyEngine,
  type ChannelGatewayPort,
  type GatewayEvent,
  type InboundMessageEvent,
  type TurnSummary,
} from "../src/presets/chat-proxy/index.js";

describe("v0.5.0 Complete Audit Store, Secret Redaction & Admin Audit APIs", () => {
  it("redacts secrets recursively without corrupting normal fields", () => {
    const cleaned = redactSecrets({
      authorization: "Bearer sk-1234567890abcdef",
      cookie: "session=supersecret",
      nested: {
        api_key: "key_999",
        note: "Header was Bearer abcdefgh12345678 in log",
        acpSessionId: "acp_12345",
      },
    });
    assert.equal(cleaned.authorization, "[REDACTED]");
    assert.equal(cleaned.cookie, "[REDACTED]");
    assert.equal(cleaned.nested.api_key, "[REDACTED]");
    assert.equal(cleaned.nested.note, "Header was Bearer [REDACTED] in log");
    assert.equal(cleaned.nested.acpSessionId, "acp_12345");
  });

  it("persists inbound decisions, full turn transcripts, MCP tool calls, sensitive actions, analytics, and JSONL/CSV exports", async () => {
    let emit!: (ev: GatewayEvent) => Promise<void>;
    const sentTexts: string[] = [];
    const gateway: ChannelGatewayPort = {
      provider: "mock-audit",
      async start(cb) {
        emit = async (ev) => {
          await cb(ev);
        };
      },
      async stop() {},
      async sendMessage(msg) {
        sentTexts.push(msg.text);
        return { delivered: true, msgId: "m_out_1" };
      },
      async listChatMembers() {
        return [{ userId: "u_alice", name: "Alice" }];
      },
      async searchDirectory() {
        return [{ kind: "user", id: "u_bob", name: "Bob" }];
      },
      async forwardMessages(req) {
        return { delivered: true, targetChatId: req.targetChatId ?? "dm_bob", msgIds: ["fwd_1"] };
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
          acpSessionId: `acp_${args.sessionUuid.slice(0, 6)}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "list_chat_members", {
          query: "Alice",
        });
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "search_directory", {
          query: "Bob",
        });
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "forward_message", {
          message_ids: ["m_1"],
          target_user_id: "u_bob",
          merge: true,
        });
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: "Done @Alice, forwarded!",
          mentions: [{ user_id: "u_alice", name: "Alice" }],
        });
        return { stopReason: "end_turn", assistantText: "All done.", cancelled: false };
      },
      async shutdown() {},
    };

    const policy = new PolicyEngine({
      ownerIds: ["u_owner"],
      replySignature: "[from Agent]",
      modeDefaults: {
        interactive: {
          agent: "agy",
          profile: "owner",
          stealth: false,
          requireReply: true,
          ports: ["direct_reply", "whisper_owner"],
          memoryScopes: ["personal", "shared"],
        },
      },
      rules: [
        {
          name: "owner_cmd",
          who: ["owner"],
          where: ["*"],
          trigger: "command:/o",
          mode: "interactive",
          agent: "agy",
          profile: "owner",
          ports: ["direct_reply", "whisper_owner"],
        },
      ],
    });

    runtime = new SessionRuntime({ store, acp });
    const settled: TurnSummary[] = [];
    const orchestrator = new ChatProxyOrchestrator({
      runtime,
      gateway,
      policy,
      coalescerConfig: { interactiveWindowMs: 5 },
      onTurnSettled: (s) => settled.push(s),
    });

    const admin = new AdminHttpServer({
      runtime,
      extraRoutes: createChatProxyAdminRoutes(orchestrator),
    });

    await orchestrator.start();
    const port = await admin.start();
    const base = `http://127.0.0.1:${port}`;

    try {
      // 1. Send an ignored message (should still appear in inbound audit!)
      const ignoredEv: InboundMessageEvent = {
        type: "message.received",
        seq: 1,
        traceId: "tr_ign_1",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_ign_1",
          chatId: "oc_random",
          chatType: "group",
          scope: "chat",
          anchor: "main",
          msgType: "text",
          content: "random chatter",
        },
        sender: { id: "u_stranger", name: "Stranger", isSelfAccount: false, isBot: false, isExternal: false },
        conversation: { name: "Random Group", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      };
      await emit(ignoredEv);

      // 2. Send an allowed owner command message
      const allowEv: InboundMessageEvent = {
        type: "message.received",
        seq: 2,
        traceId: "tr_ok_1",
        source: "live",
        accountId: "acc1",
        eventTimeMs: Date.now(),
        message: {
          msgId: "m_1",
          chatId: "oc_team",
          chatType: "group",
          scope: "chat",
          anchor: "main",
          msgType: "text",
          content: "/o 转发给 Bob 并 @Alice",
        },
        sender: { id: "u_owner", name: "Owner", isSelfAccount: true, isBot: false, isExternal: false },
        conversation: { name: "Team", isExternal: false, isSelfChat: false },
        flags: { atMe: false, isGatewayEcho: false },
      };
      await emit(allowEv);

      for (let i = 0; i < 60 && settled.length < 1; i++) {
        await new Promise((r) => setTimeout(r, 20));
      }
      assert.equal(settled.length, 1);
      assert.equal(sentTexts[0], "Done @Alice, forwarded!\n\n[from Agent]");

      // 3. Query inbound audit API
      const inboundResp = (await (await fetch(`${base}/api/chat/audit/inbound`)).json()) as {
        records: Array<{ msgId: string; verdict: string; traceId?: string }>;
      };
      assert.equal(inboundResp.records.length, 2);
      const allowRow = inboundResp.records.find((r) => r.msgId === "m_1");
      const ignRow = inboundResp.records.find((r) => r.msgId === "m_ign_1");
      assert.equal(ignRow?.verdict, "ignore");
      assert.equal(allowRow?.verdict, "allow");
      assert.equal(allowRow?.traceId, "tr_ok_1");

      // 4. Query full turn detail (transcript + MCP tool events + actions)
      const detailResp = (await (await fetch(`${base}/api/audit/turns/tr_ok_1`)).json()) as {
        turn: { traceId: string; workerId: string; toolCallCount: number; inputText: string; assistantText: string };
        events: Array<{ kind: string; title: string }>;
        actions: Array<{ category: string; action: string }>;
      };
      assert.equal(detailResp.turn.workerId, "agy");
      assert.equal(detailResp.turn.toolCallCount, 4);
      assert.ok(detailResp.turn.inputText.includes("转发给 Bob"));
      assert.equal(detailResp.turn.assistantText, "All done.");
      assert.equal(detailResp.events.filter((e) => e.kind === "mcp_tool_call").length, 4);
      assert.ok(detailResp.actions.some((a) => a.category === "outbound" && a.action === "send_message"));
      assert.ok(detailResp.actions.some((a) => a.category === "forward" && a.action === "forward_message.merge"));
      assert.ok(detailResp.actions.some((a) => a.category === "directory" && a.action === "search_directory"));

      // 5. Query session transcript
      const sk = settled[0]!.sessionKey;
      const trResp = (await (
        await fetch(`${base}/api/audit/sessions/${encodeURIComponent(sk)}/transcript`)
      ).json()) as { turns: Array<{ turn: { traceId: string } }> };
      assert.equal(trResp.turns.length, 1);
      assert.equal(trResp.turns[0]?.turn.traceId, "tr_ok_1");

      // 6. Query analytics & CSV/JSONL export
      const analytics = (await (await fetch(`${base}/api/audit/analytics?windowHours=24`)).json()) as {
        totalTurns: number;
        totalToolCalls: number;
        totalActions: number;
      };
      assert.equal(analytics.totalTurns, 1);
      assert.equal(analytics.totalToolCalls, 4);
      assert.ok(analytics.totalActions >= 4);

      const csvRes = await fetch(`${base}/api/audit/export?table=actions&format=csv`);
      assert.equal(csvRes.status, 200);
      const csvText = await csvRes.text();
      assert.ok(csvText.includes("forward_message.merge"));
      assert.ok(csvText.includes("send_message"));
    } finally {
      await admin.stop();
      await orchestrator.stop();
      store.close();
    }
  });
});
