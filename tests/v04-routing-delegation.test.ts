import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  createDelegateToWorkerTool,
  createKeywordRouter,
  HumanEscalationBroker,
  KernelStore,
  ObservabilityBus,
  resolveTurnRoute,
  SessionRuntime,
  WorkflowRunner,
  type AcpBackend,
  type NormalizedAgentEvent,
} from "../src/kernel/index.js";
import {
  ChatProxyOrchestrator,
  parsePolicyYaml,
  PolicyEngine,
  PolicyValidationError,
  type ChannelGatewayPort,
  type GatewayEvent,
  type InboundMessageEvent,
  type OutboundMessage,
  type TurnSummary,
} from "../src/presets/chat-proxy/index.js";

describe("v0.4 Layer 1: TurnRouter (allowlist, stickiness, timeout fail-open)", () => {
  const candidates = [
    { id: "dev_worker", description: "Write code and fix bugs" },
    { id: "review_worker", description: "Code review and architecture audit" },
    { id: "ops_worker", description: "Investigate production logs" },
  ];

  it("routes semantically within allowlist, blocks disallowed agents, and honors stickiness + timeout fallback", async () => {
    const bus = new ObservabilityBus();
    const events: NormalizedAgentEvent[] = [];
    bus.subscribe((e) => events.push(e));

    const kwRouter = createKeywordRouter([
      { pattern: /review|CR/i, agent: "review_worker", reason: "code_review_intent" },
      { pattern: /log|报错/i, agent: "ops_worker", reason: "ops_log_intent" },
      { pattern: /开发|实现/i, agent: "dev_worker", reason: "dev_intent" },
    ]);

    // 1. First turn picks review_worker
    const r1 = await resolveTurnRoute({
      traceId: "tr_1",
      scopeKey: "scope:1",
      inputPreview: "Please review this PR #42",
      candidates,
      router: kwRouter,
      observability: bus,
    });
    assert.equal(r1.agent, "review_worker");
    assert.equal(r1.strategy, "router");
    assert.equal(r1.reason, "code_review_intent");

    // 2. Follow-up turn sticks to previousAgent without switching mid-conversation
    const r2 = await resolveTurnRoute({
      traceId: "tr_2",
      scopeKey: "scope:1",
      inputPreview: "Can you explain line 12?",
      candidates,
      router: kwRouter,
      previousAgent: "review_worker",
      sticky: true,
      observability: bus,
    });
    assert.equal(r2.agent, "review_worker");
    assert.equal(r2.strategy, "sticky");

    // 3. Disallowed agent returned by rogue router is rejected -> falls back safely
    const rRogue = await resolveTurnRoute({
      traceId: "tr_3",
      scopeKey: "scope:2",
      inputPreview: "hack",
      candidates,
      fallbackAgent: "ops_worker",
      router: () => ({ agent: "owner_super_agent", reason: "rogue" }),
      observability: bus,
    });
    assert.equal(rRogue.agent, "ops_worker");
    assert.equal(rRogue.strategy, "fallback");
    assert.ok(rRogue.reason?.includes("disallowed"));

    // 4. Slow router times out and fails open to fallbackAgent
    const rTimeout = await resolveTurnRoute({
      traceId: "tr_4",
      scopeKey: "scope:3",
      inputPreview: "slow",
      candidates,
      fallbackAgent: "dev_worker",
      timeoutMs: 25,
      router: async (_ctx, signal) => {
        await new Promise((resolve) => {
          signal?.addEventListener("abort", resolve, { once: true });
        });
        return null;
      },
      observability: bus,
    });
    assert.equal(rTimeout.agent, "dev_worker");
    assert.equal(rTimeout.strategy, "fallback");

    assert.equal(events.filter((e) => e.kind === "route_selected").length, 4);
  });
});

describe("v0.4 Layer 1: delegate_to_worker & WorkflowRunner (Design -> Human Gate -> Dev <-> Test)", () => {
  it("runs coordinator delegation (design -> develop -> test) and enforces target allowlist + budget + anti-recursion", async () => {
    const events: NormalizedAgentEvent[] = [];
    const executedAgents: string[] = [];

    let runtime!: SessionRuntime;
    const mockAcp: AcpBackend = {
      async ensureSession(args) {
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: `acp_${args.session.agent}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        executedAgents.push(input.session.agent);

        if (input.session.agent === "coordinator") {
          const d1 = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "delegate_to_worker", {
            target: "design_worker",
            task: "Design caching layer",
          });
          assert.equal(d1.isError, undefined);
          const designOut = (JSON.parse(d1.content[0]!.text) as { output: string }).output;

          const d2 = await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "delegate_to_worker", {
            target: "develop_worker",
            task: "Implement caching layer",
            context: designOut,
          });
          assert.equal(d2.isError, undefined);

          // Disallowed target must fail closed
          const badTarget = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "delegate_to_worker",
            { target: "prod_destroyer", task: "nope" }
          );
          assert.equal(badTarget.isError, true);

          // 3rd valid call exceeds maxCallsPerTurn=2 -> rejected
          const overBudget = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "delegate_to_worker",
            { target: "test_worker", task: "run tests" }
          );
          assert.equal(overBudget.isError, true);
          assert.ok(overBudget.content[0]?.text.includes("max_delegations_per_turn_exceeded"));

          return { stopReason: "end_turn", assistantText: "coordinator_done", cancelled: false };
        }

        // Verify child workers NEVER have delegate_to_worker mounted (physical anti-recursion!)
        const childTryDelegate = await runtime.mcpHub.invokeTool(
          input.handle.sessionUuid,
          "delegate_to_worker",
          { target: "test_worker", task: "recurse" }
        );
        assert.equal(childTryDelegate.isError, true);

        return {
          stopReason: "end_turn",
          assistantText: `output_from_${input.session.agent}`,
          cancelled: false,
        };
      },
      async shutdown() {},
    };

    runtime = new SessionRuntime({
      acp: mockAcp,
      lanes: { default: 4, delegate: 4 },
    });
    runtime.observability.subscribe((e) => events.push(e));

    await runtime.start();
    try {
      const delegateTool = createDelegateToWorkerTool({
        runtime,
        maxCallsPerTurn: 2,
        targets: [
          { name: "design_worker", description: "Architecture design", systemPrompt: "Architect" },
          { name: "develop_worker", description: "Code implementation", systemPrompt: "Engineer" },
          { name: "test_worker", description: "Automated testing", systemPrompt: "QA" },
        ],
      });

      const res = await runtime.runTurn({
        session: { sessionKey: "req:feature-1", agent: "coordinator" },
        prompt: "Build feature 1",
        tools: [delegateTool],
      });

      assert.equal(res.status, "completed");
      assert.deepEqual(executedAgents, ["coordinator", "design_worker", "develop_worker"]);
      assert.equal(events.filter((e) => e.kind === "delegation_started").length, 2);
      assert.equal(events.filter((e) => e.kind === "delegation_completed").length, 2);
    } finally {
      await runtime.stop();
    }
  });

  it("runs WorkflowRunner (Design -> Human Gate -> Develop <-> Test loop) with bounded maxLoops", async () => {
    let testRuns = 0;
    const stagesSeen: string[] = [];

    const mockAcp: AcpBackend = {
      async ensureSession(args) {
        return {
          workerId: args.session.agent,
          sessionKey: args.session.sessionKey,
          sessionUuid: args.sessionUuid,
          acpSessionId: `acp_${args.session.agent}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        const stageId = String(input.session.metadata?.stageId ?? "");
        stagesSeen.push(`${stageId}:${input.session.agent}`);
        if (stageId === "test") {
          testRuns += 1;
          return {
            stopReason: "end_turn",
            assistantText: testRuns === 1 ? "FAIL: null check missing" : "PASS: all green",
            cancelled: false,
          };
        }
        return {
          stopReason: "end_turn",
          assistantText: `artifact_${stageId}_${stagesSeen.length}`,
          cancelled: false,
        };
      },
      async shutdown() {},
    };

    const runtime = new SessionRuntime({ acp: mockAcp, lanes: { workflow: 2 } });
    const escalationBroker = new HumanEscalationBroker();
    const runner = new WorkflowRunner(runtime);

    await runtime.start();
    try {
      const runPromise = runner.run({
        workflowId: "feat_42",
        initialInput: "Add rate limiter",
        maxLoops: 2,
        stages: [
          {
            id: "design",
            agent: "agy_design",
            buildPrompt: (s) => `Design for: ${s.initialInput}`,
            humanGate: {
              broker: escalationBroker,
              buildQuestion: (r) => ({
                question: "Approve design?",
                context: r.assistantText,
              }),
              onHumanResponse: (res) =>
                res.answered ? { action: "next" } : { action: "stop", reason: "rejected" },
            },
          },
          {
            id: "develop",
            agent: "codex_dev",
            buildPrompt: (s) =>
              `Implement design=${s.outputs.design} humanNote=${s.humanNotes.design ?? ""} feedback=${s.lastFeedback ?? ""}`,
          },
          {
            id: "test",
            agent: "codex_test",
            buildPrompt: (s) => `Test code=${s.outputs.develop}`,
            evaluateOutcome: (r) =>
              r.assistantText.startsWith("PASS")
                ? { action: "next" }
                : { action: "loop_to", stageId: "develop", feedback: r.assistantText },
          },
        ],
      });

      // Wait for design humanGate and approve it
      const deadline = Date.now() + 2000;
      while (escalationBroker.listPending().length === 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 10));
      }
      const escId = escalationBroker.listPending()[0]!.escalationId;
      escalationBroker.resolveEscalation(escId, { answer: "Looks good, proceed!" });

      const wfRes = await runPromise;
      assert.equal(wfRes.status, "completed");
      assert.equal(wfRes.state.humanNotes.design, "Looks good, proceed!");
      assert.deepEqual(stagesSeen, [
        "design:agy_design",
        "develop:codex_dev",
        "test:codex_test",
        "develop:codex_dev",
        "test:codex_test",
      ]);
    } finally {
      await runtime.stop();
    }
  });
});

describe("v0.4 Layer 2: Backward-compatible ChatProxy agent=auto routing + delegateTargets", () => {
  it("validates agent=auto requires candidateAgents and parses YAML cleanly", () => {
    assert.throws(
      () =>
        new PolicyEngine({
          ownerIds: ["ou_owner"],
          modeDefaults: {},
          rules: [
            {
              name: "missing_candidates",
              who: ["owner"],
              where: ["*"],
              trigger: "any",
              mode: "interactive",
              agent: "auto",
            },
          ],
        }),
      PolicyValidationError
    );

    const parsed = parsePolicyYaml(`
ownerIds: [ou_owner]
modeDefaults: {}
rules:
  - name: smart_dev_group
    who: ["*"]
    where: [oc_dev]
    trigger: mention_only
    mode: interactive
    agent: auto
    candidateAgents: [codex_dev, codex_review, agy_ops]
    fallbackAgent: codex_dev
    stickyRouting: true
    delegateTargets: [design_worker, develop_worker]
`);
    assert.equal(parsed.rules[0]?.agent, "auto");
    assert.deepEqual(parsed.rules[0]?.candidateAgents, ["codex_dev", "codex_review", "agy_ops"]);
    assert.deepEqual(parsed.rules[0]?.delegateTargets, ["design_worker", "develop_worker"]);
  });

  it("keeps static /g untouched while auto-routing + delegating on agent=auto rules", async () => {
    const policy = new PolicyEngine({
      ownerIds: ["ou_owner"],
      modeDefaults: {
        interactive: {
          agent: "codex",
          profile: "collab_ro",
          stealth: false,
          requireReply: true,
          ports: ["direct_reply"],
          memoryScopes: ["shared"],
        },
      },
      rules: [
        {
          name: "static_g",
          who: ["owner"],
          where: ["*"],
          trigger: "command:/g",
          mode: "interactive",
          agent: "agy_ops",
          profile: "owner",
          ports: ["direct_reply"],
        },
        {
          name: "smart_group",
          who: ["*"],
          where: ["oc_dev"],
          trigger: "mention_only",
          mode: "interactive",
          agent: "auto",
          candidateAgents: ["codex_dev", "codex_review"],
          fallbackAgent: "codex_dev",
          stickyRouting: true,
          delegateTargets: ["design_worker"],
          profile: "collab_ro",
          ports: ["direct_reply"],
        },
      ],
    });

    let routerCalls = 0;
    const kwRouter = createKeywordRouter([
      { pattern: /review|CR/i, agent: "codex_review" },
    ]);
    const countingRouter = async (ctx: Parameters<typeof kwRouter>[0], sig?: AbortSignal) => {
      routerCalls += 1;
      return kwRouter(ctx, sig);
    };

    const sent: OutboundMessage[] = [];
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
        sent.push(msg);
        return { delivered: true, msgId: `om_${sent.length}` };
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
          acpSessionId: `acp_${args.session.agent}`,
          resumed: false,
          rebuilt: false,
        };
      },
      async runTurn(input) {
        if (input.session.agent === "design_worker") {
          return { stopReason: "end_turn", assistantText: "design_spec_v1", cancelled: false };
        }
        let note = "";
        if (input.session.agent === "codex_review") {
          const delRes = await runtime.mcpHub.invokeTool(
            input.handle.sessionUuid,
            "delegate_to_worker",
            { target: "design_worker", task: "Check architecture doc" }
          );
          if (!delRes.isError) {
            note = ` + delegated:${(JSON.parse(delRes.content[0]!.text) as { output: string }).output}`;
          }
        }
        await runtime.mcpHub.invokeTool(input.handle.sessionUuid, "send_message", {
          text: `Handled by ${input.session.agent}${note}`,
        });
        return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
      },
      async shutdown() {},
    };

    runtime = new SessionRuntime({ acp, store, lanes: { interactive: 4, delegate: 4 } });
    const orch = new ChatProxyOrchestrator({
      runtime,
      gateway,
      policy,
      router: countingRouter,
      workerProfiles: [
        { id: "codex_dev", description: "Code development" },
        { id: "codex_review", description: "Code review" },
        { id: "design_worker", description: "Architecture design" },
      ],
      coalescerConfig: { interactiveWindowMs: 5 },
      onTurnSettled: (s) => settled.push(s),
    });

    await orch.start();
    try {
      // 1. Static `/g` bypasses router completely (routerCalls stays 0!)
      await emit(makeInbound("m1", "oc_dev", "ou_owner", "/g quick check", true, false));
      await waitFor(() => settled.length >= 1);
      assert.equal(routerCalls, 0);
      assert.equal(settled[0]?.agent, "agy_ops");

      // 2. `agent: auto` routes review message to `codex_review` and delegates to `design_worker`
      await emit(makeInbound("m2", "oc_dev", "ou_peer", "@me please review PR #8", false, true));
      await waitFor(() => settled.length >= 2);
      assert.equal(routerCalls, 1);
      assert.equal(settled[1]?.agent, "codex_review");
      assert.ok(sent[1]?.text.includes("delegated:design_spec_v1"));

      // 3. Follow-up in same thread sticks to `codex_review` (routerCalls still 1!)
      await emit(makeInbound("m3", "oc_dev", "ou_peer", "what about error handling?", false, false));
      await waitFor(() => settled.length >= 3);
      assert.equal(routerCalls, 1);
      assert.equal(settled[2]?.agent, "codex_review");
    } finally {
      await orch.stop();
      store.close();
    }
  });
});

function makeInbound(
  msgId: string,
  chatId: string,
  senderId: string,
  content: string,
  isSelfAccount: boolean,
  atMe: boolean
): InboundMessageEvent {
  return {
    type: "message.received",
    seq: 1,
    traceId: `tr_${msgId}`,
    source: "live",
    accountId: "acc_1",
    eventTimeMs: Date.now(),
    message: {
      msgId,
      chatId,
      chatType: "group",
      scope: "chat",
      anchor: "main",
      msgType: "text",
      content,
    },
    sender: {
      id: senderId,
      isSelfAccount,
      isBot: false,
      isExternal: false,
    },
    conversation: {
      isExternal: false,
      isSelfChat: false,
    },
    flags: { atMe, isGatewayEcho: false },
  };
}

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 15));
  }
  assert.ok(predicate(), "Timed out waiting for condition");
}
