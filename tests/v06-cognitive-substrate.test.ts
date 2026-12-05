import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import {
  AdminHttpServer,
  SessionRuntime,
  type AcpBackend,
  type AcpSessionHandle,
  type AcpTurnInput,
  type AcpTurnResult,
  type TurnInputEnvelope,
} from "../src/kernel/index.js";
import {
  CognitiveContextCompiler,
  GitWikiVault,
  InboxStore,
  MemoryStore,
  OpenAIDecisionsEngine,
  RingViolationError,
  TaskRunner,
  TaskStore,
  WikiStore,
  buildAccessScope,
  computeTaintedRing,
  createCognitiveAdminRoutes,
  mapSecLabelToRing,
  parseTaskPolicyYaml,
  runCognitiveEval,
  type TaskExecutionStrategy,
} from "../src/presets/cognitive-memory/index.js";

class MockAcpBackend implements AcpBackend {
  lastPrompt?: string | TurnInputEnvelope;

  async ensureSession(args: {
    session: { sessionKey: string; agent: string };
    sessionUuid: string;
  }): Promise<AcpSessionHandle> {
    return {
      workerId: args.session.agent,
      sessionKey: args.session.sessionKey,
      sessionUuid: args.sessionUuid,
      acpSessionId: `acp_${args.sessionUuid.slice(0, 8)}`,
      resumed: false,
      rebuilt: false,
    };
  }

  async runTurn(input: AcpTurnInput): Promise<AcpTurnResult> {
    this.lastPrompt = input.prompt;
    return { stopReason: "end_turn", assistantText: "ok", cancelled: false };
  }

  async shutdown(): Promise<void> {}
}

test("v0.7 4-block cog-eval harness passes 7/7 invariants with 0 leaks", async () => {
  const report = await runCognitiveEval();
  assert.equal(report.leakCount, 0);
  assert.equal(
    report.passed,
    true,
    `cog-eval failed: ${JSON.stringify(report.cases.filter((c) => !c.passed), null, 2)}`
  );
  assert.equal(report.passedCases, 7);
});

test("v0.7 4-Ring taint propagation & secLabel mapping enforce strictest floor", () => {
  assert.equal(computeTaintedRing(["external_safe", "team_shared"]), "team_shared");
  assert.equal(computeTaintedRing(["team_shared", "owner_private"]), "owner_private");
  assert.equal(computeTaintedRing(["chat_local:c1", "chat_local:c2"]), "owner_private");
  assert.equal(computeTaintedRing([]), "owner_private");

  assert.equal(mapSecLabelToRing("L4"), "owner_private");
  assert.equal(mapSecLabelToRing("L2"), "team_shared");
  assert.equal(mapSecLabelToRing("L1"), "external_safe");
  assert.equal(mapSecLabelToRing(undefined, "oc_1"), "chat_local:oc_1");
});

test("v0.7 Layer 1 ContextProvider injects 4-block hot context as context_only & records audit funnel", async () => {
  const acp = new MockAcpBackend();
  const runtime = new SessionRuntime({ acp });
  const db = runtime.store.getDatabase();
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);

  memories.add({
    kind: "preference",
    content: "汇报时先给结论，再贴证据链接",
    ring: "team_shared",
    verification: "owner_verified",
    sourceRef: "manual:owner",
  });
  tasks.upsert({
    title: "评审 Q4 产品 PRD",
    category: "prd_review",
    priority: "p1",
    chatId: "chat_pm",
    ring: "chat_local:chat_pm",
  });

  const compiler = new CognitiveContextCompiler({ wiki, memories, tasks, inbox });
  const provider = compiler.asContextProvider(() => ({
    scope: buildAccessScope({ audience: "internal_group", chatId: "chat_pm" }),
    chatId: "chat_pm",
  }));

  const res = await runtime.runTurn({
    traceId: "tr_v07_ctx",
    session: { sessionKey: "chat:pm:main", agent: "mock" },
    contextProviders: [provider],
    prompt: {
      schema: "acp-runtime-turn/v1",
      traceId: "tr_v07_ctx",
      sessionKey: "chat:pm:main",
      mode: "interactive",
      items: [
        {
          id: "m1",
          producer: "human",
          integrity: "adapter_asserted",
          relation: "current_message",
          instructionScope: "actionable",
          timestampMs: Date.now(),
          text: "看看 PRD 待办",
        },
      ],
    },
  });

  assert.equal(res.status, "completed");
  assert.ok(acp.lastPrompt && typeof acp.lastPrompt !== "string");
  const injected = acp.lastPrompt.items.find((i) => i.relation === "context_provider:cognitive-context");
  assert.ok(injected);
  assert.equal(injected.instructionScope, "context_only");
  assert.match(injected.text, /先给结论/);
  assert.match(injected.text, /评审 Q4 产品 PRD/);

  const detail = runtime.audit.getTurnDetail("tr_v07_ctx");
  assert.equal(detail.retrievals.length, 1);
  assert.equal(detail.retrievals[0]!.mode, "hot_context");

  await runtime.stop();
});

test("v0.7 Block 3 TaskRunner supports non-R&D strategies, mid-flight handoff, and idempotent wakeup", async () => {
  const tasks = new TaskStore(":memory:");
  const inbox = new InboxStore(":memory:");

  const prdPrepStrategy: TaskExecutionStrategy = {
    name: "agent_prep",
    defaultExecutor: "agent",
    async execute() {
      // Mid-flight: Agent summarizes PRD risks, then hands off cleanly to human_only on the SAME task!
      return {
        kind: "handoff",
        targetStrategy: "human_only",
        targetExecutor: "human",
        reason: "prd_draft_ready_for_human_decision",
        artifacts: { prdSummary: "发现 2 处接口边界待产品确认" },
        notifyInbox: {
          kind: "task_handoff",
          title: "PRD 初审已完成，请拍板 2 处风险",
          summary: "已将初审意见附在原待办中",
        },
      };
    },
  };

  const policy = parseTaskPolicyYaml(`
defaultStrategyChain: [ask_owner, human_only]
rules:
  - name: prd_review_prep
    match:
      categories: [prd_review]
    strategyChain: [agent_prep, human_only]
`);

  const runner = new TaskRunner({
    tasks,
    inbox,
    policy,
    strategies: [prdPrepStrategy],
  });

  const { task } = tasks.upsert({
    title: "评审搜索改版 PRD",
    category: "prd_review",
    priority: "p1",
    threadRef: "chat_pm:root_99",
    ring: "chat_local:chat_pm",
  });
  assert.ok(task);

  const after = await runner.runTask(task.id);
  assert.equal(after?.executor, "human");
  assert.equal(after?.strategy, "human_only");
  assert.equal(after?.artifacts.prdSummary, "发现 2 处接口边界待产品确认");

  // Still ONLY 1 real work task in Tasks table, and 1 clean handoff card in Inbox!
  const allTasks = tasks.list({}, buildAccessScope({ audience: "owner_dm", chatId: "chat_pm" }));
  assert.equal(allTasks.length, 1);
  const inboxItems = inbox.list({ status: "pending" }, buildAccessScope({ audience: "owner_dm" }));
  assert.equal(inboxItems.length, 1);
  assert.equal(inboxItems[0]!.parentTaskId, task.id);

  // Thread reply closes task idempotently
  const w1 = await runner.dispatchEvent({
    eventId: "ev_same_1",
    source: "thread_reply",
    threadRef: "chat_pm:root_99",
    kind: "owner_completed",
  });
  assert.equal(w1.length, 1);
  assert.equal(w1[0]!.status, "done");

  // Duplicate eventId is ignored
  const w2 = await runner.dispatchEvent({
    eventId: "ev_same_1",
    source: "thread_reply",
    threadRef: "chat_pm:root_99",
    kind: "owner_completed",
  });
  assert.equal(w2.length, 0);

  tasks.close();
  inbox.close();
});

test("v0.7 Block 1 GitWikiVault preserves inline human_locked blocks", () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "v07-wiki-"));
  const wiki = new WikiStore(":memory:");
  try {
    const vault = new GitWikiVault({ rootDir: tmpDir });
    vault.writeManualPage({
      slug: "topics/guide",
      markdown: [
        "---",
        "title: 协作指南",
        "ring: team_shared",
        "---",
        "",
        "## 公开条款",
        "旧内容",
        "",
        "<!-- human_locked:start -->",
        "手写锁定段落",
        "<!-- human_locked:end -->",
      ].join("\n"),
      store: wiki,
    });
    const res = vault.writeCompiledPage({
      slug: "topics/guide",
      frontmatter: { title: "协作指南", ring: "team_shared" },
      body: "## 公开条款\n新编译内容",
      store: wiki,
    });
    assert.equal(res.written, true);
    const raw = vault.readRaw("topics/guide")!;
    assert.match(raw, /新编译内容/);
    assert.match(raw, /手写锁定段落/);
  } finally {
    wiki.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("v0.7 OpenAIDecisionsEngine contract + HTTP 429 fail-safe fallback", async () => {
  const mockEngine = new OpenAIDecisionsEngine({
    apiKey: "test-key",
    fetchFn: async (_u, init) => {
      const body = JSON.parse(String(init?.body ?? "{}")) as {
        model: string;
        questions: Array<{ name: string; type: string }>;
      };
      assert.equal(body.model, "gpt-6-luna");
      const answers = body.questions.map((q) => {
        if (q.type === "score") {
          return { type: "score", name: q.name, score: 3, confidence: 0.92 };
        }
        if (q.type === "choice") {
          return {
            type: "choice",
            name: q.name,
            choice: q.name === "verdict" ? "prep_only" : q.name === "action" ? "SUPERSEDE" : "E0",
            confidence: 0.88,
          };
        }
        return { type: "predicate", name: q.name, probability: 0.9 };
      });
      return new Response(JSON.stringify({ id: "dec_1", model: "gpt-6-luna", answers }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    },
  });

  const feas = await mockEngine.assessTaskFeasibility({
    title: "评审产品 PRD",
    detail: "需要确认新接口方案",
    category: "prd_review",
  });
  assert.equal(feas.verdict, "prep_only");
  assert.equal(feas.fallbackUsed, false);

  const limited = new OpenAIDecisionsEngine({
    apiKey: "test-key",
    fetchFn: async () => new Response("rate limited", { status: 429 }),
  });
  const fb = await limited.detectTodo("请明天帮忙评审 PRD");
  assert.equal(fb.fallbackUsed, true);
  assert.equal(fb.isTodo, true);
});

test("v0.7 Admin REST API serves all 4 blocks cleanly with 4-Ring recall simulator", async () => {
  const acp = new MockAcpBackend();
  const runtime = new SessionRuntime({ acp });
  const db = runtime.store.getDatabase();
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);
  const taskRunner = new TaskRunner({ tasks, inbox });
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "v07-admin-wiki-"));
  const wikiVault = new GitWikiVault({ rootDir: tmpDir });

  const admin = new AdminHttpServer({
    runtime,
    extraRoutes: [
      createCognitiveAdminRoutes({
        wiki,
        wikiVault,
        memories,
        tasks,
        taskRunner,
        inbox,
        auditStore: runtime.audit,
      }),
    ],
  });

  try {
    await admin.start();
    const base = admin.getBaseUrl();

    // Add private memory
    const memResp = await fetch(`${base}/api/cognitive/memories`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        kind: "fact",
        subject: "Apollo",
        aliases: ["阿波罗"],
        content: "Apollo 私有预算上限 200 万",
        ring: "owner_private",
      }),
    });
    assert.equal(memResp.status, 201);

    // Recall simulate external -> 0 items; owner_dm -> 1 item
    const extSim = await fetch(`${base}/api/cognitive/recall/simulate`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "阿波罗 预算", audience: "external" }),
    });
    assert.equal(((await extSim.json()) as { items: unknown[] }).items.length, 0);

    const ownerSim = await fetch(`${base}/api/cognitive/recall/simulate`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "阿波罗 预算", audience: "owner_dm" }),
    });
    assert.equal(((await ownerSim.json()) as { items: unknown[] }).items.length, 1);

    // Create task + run default ask_owner -> creates 1 inbox item -> resolve inbox -> task hands off to human_only
    const taskResp = await fetch(`${base}/api/cognitive/tasks`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ title: "核对文档权限", category: "ops", ring: "owner_private" }),
    });
    assert.equal(taskResp.status, 201);
    const { task } = (await taskResp.json()) as { task: { id: string } };

    const runResp = await fetch(`${base}/api/cognitive/tasks/${task.id}/run`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{}",
    });
    assert.equal(runResp.status, 200);

    const inboxResp = await fetch(`${base}/api/cognitive/inbox?status=pending`);
    const { items } = (await inboxResp.json()) as { items: Array<{ id: string }> };
    assert.equal(items.length, 1);

    const resolveResp = await fetch(`${base}/api/cognitive/inbox/${items[0]!.id}/resolve`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ chosenOptionId: "human_only" }),
    });
    assert.equal(resolveResp.status, 200);

    // Stats endpoint
    const statsResp = await fetch(`${base}/api/cognitive/stats`);
    const { stats } = (await statsResp.json()) as {
      stats: { tasksByStatus: Record<string, number>; inboxByStatus: Record<string, number> };
    };
    assert.equal(stats.inboxByStatus.resolved, 1);
    assert.ok((stats.tasksByStatus.waiting_external ?? 0) >= 1);
  } finally {
    await admin.stop();
    await runtime.stop();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("v0.7 Memory mandatory provenance & RingViolationError enforcement", () => {
  const memories = new MemoryStore(":memory:");
  assert.throws(
    () =>
      memories.add({
        kind: "fact",
        content: "无出处记忆",
        ring: "owner_private",
        sourceRef: "",
      }),
    /mandatory provenance/
  );
  assert.throws(
    () =>
      memories.add({
        kind: "fact",
        content: "非法环",
        ring: "bad_ring" as unknown as "owner_private",
        sourceRef: "manual",
      }),
    RingViolationError
  );
  memories.close();
});
