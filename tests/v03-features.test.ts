import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  AdminHttpServer,
  createAskHumanTool,
  HumanEscalationBroker,
  KernelStore,
  SessionRuntime,
  type AcpBackend,
  type HumanEscalationRequest,
} from "../src/kernel/index.js";
import {
  ChatProxyOrchestrator,
  createChatProxyAdminRoutes,
  parsePolicyYaml,
  parseWorkersYaml,
  PolicyEngine,
  PolicyHotReloader,
  PolicyValidationError,
  type ChannelGatewayPort,
  type GatewayEvent,
  type InboundMessageEvent,
  type OutboundMessage,
  type PolicyConfig,
  type TurnSummary,
} from "../src/presets/chat-proxy/index.js";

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
      chatId: overrides.chatId ?? "oc_ignore_1",
      chatType: overrides.chatType ?? "group",
      scope: overrides.scope ?? "chat",
      anchor: overrides.anchor ?? "main",
      msgType: "text",
      content: overrides.content ?? "hello",
    },
    sender: {
      id: overrides.senderId ?? "ou_peer",
      name: "Peer",
      isSelfAccount: overrides.isSelfAccount ?? false,
      isBot: false,
      isExternal: false,
    },
    conversation: {
      name: "Chat",
      isExternal: false,
      isSelfChat: false,
    },
    flags: {
      atMe: overrides.atMe ?? false,
      isGatewayEcho: false,
    },
  };
}

describe("v0.3 Layer 1: HumanEscalationBroker + AdminHttpServer (HTTP + SSE)", () => {
  it("supports ask_human escalation and responds over AdminHttpServer + streams live SSE events", async () => {
    const notified: HumanEscalationRequest[] = [];
    const escalationBroker = new HumanEscalationBroker({
      notifier: {
        async notifyEscalation(req) {
          notified.push(req);
          return { handleId: `esc_card_${notified.length}` };
        },
      },
      defaultTimeoutMs: 5_000,
    });

    let capturedAnswer = "";
    const mockAcp: AcpBackend = {
      async ensureSession(args) {
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: "acp_esc_1",
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        const res = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "ask_human", {
          question: "Can we move Thursday review to Friday?",
          context: "Peer asked in DM",
          options: [
            { id: "yes", label: "Approve" },
            { id: "no", label: "Decline" },
          ],
        });
        assert.equal(res.isError, undefined);
        const parsed = JSON.parse(res.content[0]!.text) as { answered: boolean; answer?: string };
        assert.equal(parsed.answered, true);
        capturedAnswer = parsed.answer ?? "";
        return { stopReason: "end_turn", assistantText: `Done: ${capturedAnswer}`, cancelled: false };
      },
      async shutdown() {},
    };

    const runtime = new SessionRuntime({ acp: mockAcp });
    const admin = new AdminHttpServer({
      runtime,
      escalationBroker,
      authToken: "secret-admin-token",
    });

    await runtime.start();
    await admin.start();

    const sseAc = new AbortController();
    const sseChunks: string[] = [];

    try {
      const base = admin.getBaseUrl();

      // Auth guard
      const unauth = await fetch(`${base}/api/snapshot`);
      assert.equal(unauth.status, 401);

      // Open SSE stream via ?token=
      const sseResp = await fetch(`${base}/api/events?token=secret-admin-token`, {
        signal: sseAc.signal,
      });
      assert.equal(sseResp.status, 200);
      const reader = sseResp.body!.getReader();
      const decoder = new TextDecoder();
      void (async () => {
        try {
          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            sseChunks.push(decoder.decode(value, { stream: true }));
          }
        } catch {
          // Aborted on cleanup
        }
      })();

      // Start turn that pauses on ask_human
      const turnPromise = runtime.runTurn({
        traceId: "tr_ask_1",
        session: { sessionKey: "dm:peer1", agent: "codex" },
        prompt: "Handle DM",
        tools: [createAskHumanTool(escalationBroker)],
      });

      // Wait for escalation to appear in GET /api/escalations
      const deadline = Date.now() + 2000;
      let escalationId = "";
      while (!escalationId && Date.now() < deadline) {
        const listResp = await fetch(`${base}/api/escalations`, {
          headers: { authorization: "Bearer secret-admin-token" },
        });
        const data = (await listResp.json()) as { pending: HumanEscalationRequest[] };
        if (data.pending.length > 0) escalationId = data.pending[0]!.escalationId;
        else await new Promise((r) => setTimeout(r, 15));
      }
      assert.ok(escalationId, "Expected pending escalation via AdminHttpServer");
      assert.equal(notified.length, 1);

      // Answer escalation via AdminHttpServer API
      const respondResp = await fetch(`${base}/api/escalations/${escalationId}/respond`, {
        method: "POST",
        headers: {
          authorization: "Bearer secret-admin-token",
          "content-type": "application/json",
        },
        body: JSON.stringify({ answer: "Yes, Friday 2pm works!" }),
      });
      assert.equal(respondResp.status, 200);

      const result = await turnPromise;
      assert.equal(result.status, "completed");
      assert.equal(capturedAnswer, "Yes, Friday 2pm works!");

      // Verify attach + snapshot + trace APIs
      const attachResp = await fetch(`${base}/api/sessions/attach`, {
        method: "POST",
        headers: {
          authorization: "Bearer secret-admin-token",
          "content-type": "application/json",
        },
        body: JSON.stringify({
          sessionKey: "attached:1",
          agent: "agy",
          acpSessionId: "acp_old_55",
        }),
      });
      assert.equal(attachResp.status, 200);

      const traceResp = await fetch(`${base}/api/traces/tr_ask_1`, {
        headers: { authorization: "Bearer secret-admin-token" },
      });
      const traceData = (await traceResp.json()) as { events: Array<{ kind: string }> };
      assert.ok(traceData.events.some((e) => e.kind === "turn_lifecycle"));

      // SSE stream received connected + turn_lifecycle events
      await new Promise((r) => setTimeout(r, 30));
      const allSse = sseChunks.join("");
      assert.ok(allSse.includes("event: connected"));
      assert.ok(allSse.includes("event: turn_lifecycle"));
    } finally {
      sseAc.abort();
      await admin.stop();
      await runtime.stop();
    }
  });
});

describe("v0.3 Layer 2: passiveRules, interceptors, observers, /stop /clear, & Admin Routes", () => {
  it("enforces hard security invariants on passiveRules (observation-only, no direct_reply)", () => {
    const base: PolicyConfig = {
      ownerIds: ["ou_owner"],
      modeDefaults: {},
      rules: [],
      passiveRules: [
        {
          name: "bad_passive_interactive",
          who: ["*"],
          where: ["*"],
          trigger: "mention",
          mode: "interactive",
        },
      ],
    };
    assert.throws(() => new PolicyEngine(base), PolicyValidationError);

    const badPort: PolicyConfig = {
      ownerIds: ["ou_owner"],
      modeDefaults: {},
      rules: [],
      passiveRules: [
        {
          name: "bad_passive_direct_reply",
          who: ["*"],
          where: ["*"],
          trigger: "mention",
          mode: "observation",
          ports: ["direct_reply"],
        },
      ],
    };
    assert.throws(() => new PolicyEngine(badPort), PolicyValidationError);
  });

  it("runs passiveRules alongside ignore DMs and interactive groups, plus interceptors, observers, /clear, and admin draft approval", async () => {
    const policy = new PolicyEngine({
      ownerIds: ["ou_owner"],
      scopes: { open_groups: ["oc_open"] },
      modeDefaults: {
        interactive: {
          agent: "codex",
          profile: "collab_ro",
          stealth: false,
          requireReply: true,
          ports: ["direct_reply"],
          memoryScopes: ["shared"],
        },
        observation: {
          agent: "codex",
          profile: "observer_ro",
          stealth: true,
          requireReply: false,
          ports: ["submit_draft", "whisper_owner", "record_state", "silent"],
          memoryScopes: ["shared"],
        },
      },
      rules: [
        {
          name: "open_group_mention",
          who: ["*"],
          where: ["#open_groups"],
          trigger: "mention_only",
          mode: "interactive",
          agent: "codex",
          profile: "collab_ro",
        },
      ],
      passiveRules: [
        {
          name: "todo_intake",
          who: ["*"],
          where: ["*"],
          trigger: "mention", // matches @me in groups AND any p2p DM!
          mode: "observation",
          agent: "codex",
          profile: "observer_ro",
          ports: ["submit_draft", "record_state"],
        },
      ],
    });

    const urgentIntercepted: string[] = [];
    const observedUrls: string[] = [];
    const sentMessages: OutboundMessage[] = [];
    const settled: TurnSummary[] = [];
    let emit!: (ev: GatewayEvent) => Promise<void>;

    const gateway: ChannelGatewayPort = {
      provider: "mock",
      async start(onEvent) {
        emit = async (ev) => {
          await onEvent(ev);
        };
      },
      async stop() {},
      async sendMessage(msg) {
        sentMessages.push(msg);
        return { delivered: true, msgId: `om_s_${sentMessages.length}` };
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
          acpSessionId: `acp_${args.session.sessionKey}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        if (input.session.metadata?.isPassive) {
          await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "submit_draft", {
            text: `Todo draft for ${input.session.metadata.chatId}`,
            reason: "Passive todo intake",
          });
        } else {
          await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
            text: "Primary reply",
          });
        }
        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
      },
      async shutdown() {},
    };

    runtime = new SessionRuntime({ acp, store });
    const orch = new ChatProxyOrchestrator({
      runtime,
      gateway,
      policy,
      coalescerConfig: { interactiveWindowMs: 10, observationDebounceMs: 10 },
      interceptors: [
        async (ev) => {
          if (ev.message.content.startsWith("/kk")) {
            urgentIntercepted.push(ev.message.content);
            return true;
          }
          return false;
        },
      ],
      observers: [
        (ev) => {
          if (ev.message.content.includes("https://")) {
            observedUrls.push(ev.message.content);
          }
        },
      ],
      onTurnSettled: (s) => settled.push(s),
    });

    const admin = new AdminHttpServer({
      runtime,
      extraRoutes: createChatProxyAdminRoutes(orch),
    });

    await orch.start();
    await admin.start();

    try {
      // 1. Interceptor `/kk` consumes message immediately (never hits ACP), observer still sees link
      await emit(makeMsg({ msgId: "m_kk", content: "/kk urgent https://doc.example/1" }));
      assert.equal(urgentIntercepted.length, 1);
      assert.equal(observedUrls.length, 1);
      await new Promise((r) => setTimeout(r, 30));
      assert.equal(settled.length, 0);

      // 2. Ignore DM -> primary is ignore, passive rule `todo_intake` STILL runs stealthily!
      await emit(
        makeMsg({
          msgId: "m_dm",
          chatId: "oc_ignore_dm",
          chatType: "p2p",
          content: "Please check this spec tomorrow",
        })
      );
      await waitFor(() => settled.length >= 1);
      assert.equal(settled[0]?.disposition, "drafted");
      assert.equal(sentMessages.length, 0); // stealth passive rule never sends directly

      // 3. Interactive open group with @me -> runs BOTH primary reply AND passive todo_intake!
      await emit(
        makeMsg({
          msgId: "m_both",
          chatId: "oc_open",
          chatType: "group",
          atMe: true,
          content: "@me please review PR #9",
        })
      );
      await waitFor(() => settled.length >= 3);
      assert.ok(settled.some((s) => s.disposition === "answered"));
      assert.equal(settled.filter((s) => s.disposition === "drafted").length, 2);
      assert.equal(sentMessages.length, 1);

      // 4. Approve passive draft through ChatProxy AdminHttpServer route!
      const draftsResp = await fetch(`${admin.getBaseUrl()}/api/chat/drafts?status=pending`);
      const { drafts } = (await draftsResp.json()) as { drafts: Array<{ draftId: string }> };
      assert.equal(drafts.length, 2);

      const approveResp = await fetch(
        `${admin.getBaseUrl()}/api/chat/drafts/${drafts[0]!.draftId}/approve`,
        { method: "POST", headers: { "content-type": "application/json" }, body: "{}" }
      );
      assert.equal(approveResp.status, 200);
      assert.equal(sentMessages.length, 2);

      // 5. Simulate policy via AdminHttpServer
      const simResp = await fetch(`${admin.getBaseUrl()}/api/chat/policy/simulate`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          event: makeMsg({ chatId: "oc_ignore_dm", chatType: "p2p" }),
          topicPresence: false,
        }),
      });
      const simData = (await simResp.json()) as {
        grant: { verdict: string };
        passiveGrants: Array<{ ruleName: string }>;
      };
      assert.equal(simData.grant.verdict, "ignore");
      assert.equal(simData.passiveGrants[0]?.ruleName, "todo_intake");

      // 6. Built-in owner `/clear` removes persisted sessions for that (chatId, anchor)
      assert.ok(runtime.listSessions().some((s) => s.metadata.chatId === "oc_open"));
      await emit(
        makeMsg({
          msgId: "m_clear",
          chatId: "oc_open",
          senderId: "ou_owner",
          isSelfAccount: true,
          content: "/clear",
        })
      );
      assert.ok(!runtime.listSessions().some((s) => s.metadata.chatId === "oc_open"));
      assert.equal(orch.chatStore.hasTopicPresence("acc_1", "oc_open", "main"), false);
    } finally {
      await admin.stop();
      await orch.stop();
      store.close();
    }
  });

  it("allows authorized interactive non-owners to use /stop and /clear while blocking stealth/denied/unconfigured users", async () => {
    const store = new KernelStore(":memory:");
    let runtime!: SessionRuntime;
    const acp: AcpBackend = {
      async ensureSession(args) {
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: `acp_${args.session.sessionKey}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: "ok",
        });
        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
      },
      async shutdown() {},
    };
    runtime = new SessionRuntime({ acp, store });

    const policy = new PolicyEngine({
      ownerIds: ["ou_owner"],
      principals: {
        rd: ["ou_rd_1", "ou_blocked"],
      },
      scopes: {
        rd_groups: ["oc_rd_group"],
        watch_groups: ["oc_watch_group"],
      },
      modeDefaults: {},
      rules: [
        {
          name: "deny_blocked_user",
          who: ["ou_blocked"],
          where: ["*"],
          trigger: "any",
          mode: "deny",
        },
        {
          name: "rd_interactive_group",
          who: ["@rd"],
          where: ["#rd_groups"],
          trigger: "mention_only",
          mode: "interactive",
          agent: "codex",
        },
        {
          name: "watch_stealth_group",
          who: ["*"],
          where: ["#watch_groups"],
          trigger: "any",
          mode: "observation",
          agent: "codex",
        },
      ],
    });

    let emit!: (ev: GatewayEvent) => Promise<void>;
    const gateway: ChannelGatewayPort = {
      provider: "mock",
      async start(onEvent) {
        emit = async (ev) => {
          await onEvent(ev);
        };
      },
      async stop() {},
      async sendMessage() {
        return { delivered: true, msgId: "om_reply" };
      },
    };
    const orch = new ChatProxyOrchestrator({
      gateway,
      runtime,
      policy,
    });
    await orch.start();

    try {
      // Seed an interactive session in oc_rd_group from authorized @rd user
      await emit(
        makeMsg({
          msgId: "m_rd_1",
          chatId: "oc_rd_group",
          chatType: "group",
          senderId: "ou_rd_1",
          atMe: true,
          content: "@kk 帮我查一下",
        })
      );
      await waitFor(() => runtime.listSessions().some((s) => s.metadata.chatId === "oc_rd_group"));

      // Denied user CANNOT /clear oc_rd_group
      await emit(
        makeMsg({
          msgId: "m_denied_clear",
          chatId: "oc_rd_group",
          chatType: "group",
          senderId: "ou_blocked",
          content: "/clear",
        })
      );
      assert.ok(runtime.listSessions().some((s) => s.metadata.chatId === "oc_rd_group"));

      // Unconfigured user CANNOT /clear oc_rd_group
      await emit(
        makeMsg({
          msgId: "m_stranger_clear",
          chatId: "oc_rd_group",
          chatType: "group",
          senderId: "ou_stranger",
          content: "/clear",
        })
      );
      assert.ok(runtime.listSessions().some((s) => s.metadata.chatId === "oc_rd_group"));

      // Authorized @rd user CAN /stop and `@kk /clear` oc_rd_group
      await emit(
        makeMsg({
          msgId: "m_rd_stop",
          chatId: "oc_rd_group",
          chatType: "group",
          senderId: "ou_rd_1",
          content: "/stop",
        })
      );
      await emit(
        makeMsg({
          msgId: "m_rd_clear",
          chatId: "oc_rd_group",
          chatType: "group",
          senderId: "ou_rd_1",
          atMe: true,
          content: "@kk /clear",
        })
      );
      assert.ok(!runtime.listSessions().some((s) => s.metadata.chatId === "oc_rd_group"));

      // Non-owner in stealth observation group CANNOT use /stop or /clear
      const watchMsg = makeMsg({
        msgId: "m_watch_clear",
        chatId: "oc_watch_group",
        chatType: "group",
        senderId: "ou_rd_1",
        content: "/clear",
      });
      assert.equal(policy.canUseControlCommands(watchMsg), false);

      // Owner CAN still use /stop and /clear anywhere (including stealth watch group)
      const ownerWatchMsg = makeMsg({
        msgId: "m_owner_watch_clear",
        chatId: "oc_watch_group",
        chatType: "group",
        senderId: "ou_owner",
        isSelfAccount: true,
        content: "/clear",
      });
      assert.equal(policy.canUseControlCommands(ownerWatchMsg), true);

      // Verify inbound audit logged both authorized control_cmd events
      const audits = orch.chatStore.listInboundAudit({ verdict: "control_cmd", limit: 20 });
      assert.ok(audits.some((a) => a.msgId === "m_rd_stop" && a.ruleName === "builtin:/stop"));
      assert.ok(audits.some((a) => a.msgId === "m_rd_clear" && a.ruleName === "builtin:/clear"));
    } finally {
      await orch.stop();
      store.close();
    }
  });
});

describe("v0.3 YAML ConfigLoader & PolicyHotReloader", () => {
  it("parses valid YAML policy & workers with env expansion and rolls back safely on invalid hot-reload", () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "acp-cfg-"));
    const policyPath = path.join(tmpDir, "policy.yaml");

    const validYaml = `
ownerIds:
  - ou_owner
scopes:
  rd_groups:
    - oc_rd_1
modeDefaults:
  interactive:
    agent: codex
    profile: collab_ro
    stealth: false
    requireReply: true
    ports: [direct_reply]
rules:
  - name: owner_cmd_g
    who: [owner]
    where: ["*"]
    trigger: command:/g
    mode: interactive
    agent: agy
    profile: owner
    ports: [direct_reply]
    memoryScopes: [personal, shared]
    browser: full
passiveRules:
  - name: dm_todo
    who: ["*"]
    where: [p2p]
    trigger: any
    mode: observation
    ports: [record_state, whisper_owner]
`;

    try {
      const cfg = parsePolicyYaml(validYaml);
      const engine = new PolicyEngine(cfg);
      const rev1 = engine.getPolicyRevision();

      fs.writeFileSync(policyPath, validYaml, "utf8");
      const reloader = new PolicyHotReloader(policyPath, engine);

      // Write an INSECURE policy (grants profile=owner to "*") -> must fail & preserve rev1
      fs.writeFileSync(
        policyPath,
        validYaml.replace("who: [owner]", 'who: ["*"]'),
        "utf8"
      );
      const badRes = reloader.reloadNow();
      assert.equal(badRes.ok, false);
      assert.equal(engine.getPolicyRevision(), rev1);

      // Write a valid updated policy -> revision updates cleanly
      fs.writeFileSync(
        policyPath,
        validYaml.replace("oc_rd_1", "oc_rd_2"),
        "utf8"
      );
      const okRes = reloader.reloadNow();
      assert.equal(okRes.ok, true);
      if (okRes.ok) {
        assert.notEqual(okRes.revision, rev1);
      }

      // Workers YAML with ${ENV} expansion
      const workers = parseWorkersYaml(
        `
workers:
  - id: agy
    command: agy
    args: ["acp", "--stdio"]
    env:
      HOME: "\${CUSTOM_AGY_HOME}"
`,
        { CUSTOM_AGY_HOME: "/opt/agy-home" }
      );
      assert.equal(workers.length, 1);
      assert.equal(workers[0]?.env?.HOME, "/opt/agy-home");
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 15));
  }
  assert.ok(predicate(), "Timed out waiting for condition");
}
