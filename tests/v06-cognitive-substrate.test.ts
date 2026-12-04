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
  CognitiveRetrievalEngine,
  CognitiveStore,
  GitWikiVault,
  HeuristicDecisionEngine,
  OpenAIDecisionsEngine,
  RingViolationError,
  buildAccessScope,
  computeTaintedRing,
  createCognitiveAdminRoutes,
  mapSecLabelToRing,
  runCognitiveEval,
  type EmbeddingProvider,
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

test("v0.6 cog-eval harness passes 7/7 invariants with 0 security leaks", async () => {
  const report = await runCognitiveEval();
  assert.equal(report.leakCount, 0, `Expected 0 leaks, got ${report.leakCount}`);
  assert.equal(
    report.passed,
    true,
    `cog-eval failed: ${JSON.stringify(report.cases.filter((c) => !c.passed), null, 2)}`
  );
  assert.equal(report.passedCases, 7);
});

test("v0.6 4-Ring taint propagation & secLabel mapping enforce strictest floor", () => {
  assert.equal(computeTaintedRing(["external_safe", "team_shared"]), "team_shared");
  assert.equal(computeTaintedRing(["team_shared", "owner_private"]), "owner_private");
  assert.equal(computeTaintedRing(["chat_local:c1", "team_shared"]), "chat_local:c1");
  // Cross-chat mixing MUST escalate to owner_private
  assert.equal(computeTaintedRing(["chat_local:c1", "chat_local:c2"]), "owner_private");
  assert.equal(computeTaintedRing([]), "owner_private");

  assert.equal(mapSecLabelToRing("L4"), "owner_private");
  assert.equal(mapSecLabelToRing("L3"), "owner_private");
  assert.equal(mapSecLabelToRing("L2"), "team_shared");
  assert.equal(mapSecLabelToRing("L1"), "external_safe");
  assert.equal(mapSecLabelToRing(undefined, "oc_123"), "chat_local:oc_123");
  assert.equal(mapSecLabelToRing(undefined), "owner_private");
});

test("v0.6 Layer 1 ContextProvider injects context_only and records retrieval funnel audit", async () => {
  const acp = new MockAcpBackend();
  const runtime = new SessionRuntime({ acp });
  const cogStore = new CognitiveStore(runtime.store.getDatabase());
  const retrieval = new CognitiveRetrievalEngine({
    store: cogStore,
    auditStore: runtime.audit,
  });

  cogStore.upsertPlaybook({
    title: "简洁汇报规范",
    instructions: "先给结论，再给证据链接",
    ring: "team_shared",
    verification: "owner_verified",
    status: "active",
  });
  cogStore.upsertCommitment({
    title: "提交 v0.6 发布说明",
    chatId: "chat_dev",
    ring: "chat_local:chat_dev",
    priority: "p1",
  });

  const failingProvider = {
    name: "broken-provider",
    buildContext: () => {
      throw new Error("simulated_provider_crash");
    },
  };

  const cognitiveProvider = retrieval.asContextProvider((req) => ({
    scope: buildAccessScope({ audience: "internal_group", chatId: "chat_dev" }),
    chatId: "chat_dev",
    messageText: typeof req.prompt === "string" ? req.prompt : req.prompt.items[0]?.text,
  }));

  const res = await runtime.runTurn({
    traceId: "tr_ctx_001",
    session: { sessionKey: "chat:dev:main", agent: "mock" },
    contextProviders: [failingProvider, cognitiveProvider],
    prompt: {
      schema: "acp-runtime-turn/v1",
      traceId: "tr_ctx_001",
      sessionKey: "chat:dev:main",
      mode: "interactive",
      items: [
        {
          id: "m1",
          producer: "human",
          integrity: "adapter_asserted",
          relation: "current_message",
          instructionScope: "actionable",
          timestampMs: Date.now(),
          text: "今天有哪些待办？",
        },
      ],
    },
  });

  assert.equal(res.status, "completed");
  assert.ok(acp.lastPrompt && typeof acp.lastPrompt !== "string");
  const injected = acp.lastPrompt.items.find((i) => i.relation === "context_provider:cognitive-memory");
  assert.ok(injected, "Expected cognitive-memory context item injected into envelope");
  assert.equal(injected.instructionScope, "context_only");
  assert.match(injected.text, /简洁汇报规范/);
  assert.match(injected.text, /提交 v0\.6 发布说明/);

  const detail = runtime.audit.getTurnDetail("tr_ctx_001");
  assert.equal(detail.retrievals.length, 1);
  assert.equal(detail.retrievals[0]!.mode, "hot_context");
  assert.ok(detail.events.some((e) => e.kind === "context_provider_error"));
  assert.ok(detail.events.some((e) => e.kind === "context_retrieval"));

  await runtime.stop();
});

test("v0.6 Vector cosine search respects 4-Ring ACL & ring promotion updates vector ACL", async () => {
  const store = new CognitiveStore(":memory:");
  const mockEmbedder: EmbeddingProvider = {
    modelName: "mock-embed-3d",
    async embed(texts) {
      return texts.map((t) =>
        t.includes("预算") || t.includes("budget") ? [1, 0, 0] : [0, 1, 0]
      );
    },
  };

  const retrieval = new CognitiveRetrievalEngine({
    store,
    embeddingProvider: mockEmbedder,
    decisionEngine: new HeuristicDecisionEngine(),
    minDecisionScore: 0.0,
  });

  const privClaim = store.createClaim({
    category: "fact",
    statement: "Q4 confidential budget allocation is 5M USD",
    ring: "owner_private",
    inlineEvidence: { sourceKind: "manual", excerpt: "CFO mail", ring: "owner_private" },
  });
  store.upsertEmbedding({
    targetKind: "claim",
    targetId: privClaim.id,
    model: "mock-embed-3d",
    ring: "owner_private",
    vector: [1, 0, 0],
  });

  // External / internal_group MUST NOT find private claim even via exact vector match [1,0,0]
  const groupBefore = await retrieval.recall({
    query: "预算",
    scope: buildAccessScope({ audience: "internal_group", chatId: "chat_1" }),
    skipDecisionRerank: true,
  });
  assert.equal(groupBefore.items.length, 0);

  // Explicit Owner ring promotion unlocks it cleanly (and syncs embedding ring!)
  store.promoteClaimRing(privClaim.id, "team_shared", "owner_pk");
  const groupAfter = await retrieval.recall({
    query: "预算",
    scope: buildAccessScope({ audience: "internal_group", chatId: "chat_1" }),
    skipDecisionRerank: true,
  });
  assert.equal(groupAfter.items.length, 1);
  assert.equal(groupAfter.items[0]!.claim.id, privClaim.id);
  assert.equal(groupAfter.items[0]!.channels.vecRank, 1);

  store.close();
});

test("v0.6 GitWikiVault preserves inline human_locked blocks and enforces section rings", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cog-wiki-test-"));
  const store = new CognitiveStore(":memory:");
  try {
    const vault = new GitWikiVault({ rootDir: tmpDir });
    vault.writeManualPage({
      slug: "topics/architecture",
      markdown: [
        "---",
        "title: 架构规范",
        "ring: team_shared",
        "human_locked: false",
        "---",
        "",
        "## 公开设计",
        "所有服务使用 WAL SQLite 与 FTS5。",
        "",
        "## 内部备注",
        "<!-- ring:owner_private -->",
        "<!-- human_locked:start -->",
        "这是人工手写的私有红线，AI 编译必须原样保留。",
        "<!-- human_locked:end -->",
      ].join("\n"),
      store,
    });

    // AI compiles updated content — must preserve inline human_locked block!
    const writeRes = vault.writeCompiledPage({
      slug: "topics/architecture",
      frontmatter: { title: "架构规范", ring: "team_shared" },
      body: "## 公开设计\n更新后的公开架构说明。",
      store,
    });
    assert.equal(writeRes.written, true);
    const raw = vault.readRaw("topics/architecture")!;
    assert.match(raw, /更新后的公开架构说明/);
    assert.match(raw, /这是人工手写的私有红线，AI 编译必须原样保留/);

    // Section-level ring override: team_shared sees section 0 but NOT owner_private section
    const teamPage = store.getWikiPage(
      "topics/architecture",
      buildAccessScope({ audience: "internal_group" })
    );
    assert.equal(teamPage.sections.length, 1);

    const ownerPage = store.getWikiPage(
      "topics/architecture",
      buildAccessScope({ audience: "owner_dm" })
    );
    assert.ok(ownerPage.sections.length >= 1);
  } finally {
    store.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("v0.6 OpenAIDecisionsEngine sends verified /v1/decisions contract and handles HTTP 429 fallback", async () => {
  let capturedBody: Record<string, unknown> | undefined;
  const mockEngine = new OpenAIDecisionsEngine({
    apiKey: "test-key",
    model: "gpt-6-luna",
    fetchFn: async (_url, init) => {
      capturedBody = JSON.parse(String(init?.body ?? "{}"));
      const questions = (capturedBody?.questions ?? []) as Array<{ name: string; type: string }>;
      const answers = questions.map((q) => {
        if (q.type === "score") {
          return {
            type: "score",
            name: q.name,
            score: q.name === "rel_0" ? 3 : 0,
            confidence: 0.94,
            probabilities:
              q.name === "rel_0"
                ? [
                    { value: 0, label: "irrelevant", probability: 0.01 },
                    { value: 1, label: "weak", probability: 0.02 },
                    { value: 2, label: "relevant", probability: 0.07 },
                    { value: 3, label: "exact", probability: 0.9 },
                  ]
                : [
                    { value: 0, label: "irrelevant", probability: 0.95 },
                    { value: 1, label: "weak", probability: 0.05 },
                    { value: 2, label: "relevant", probability: 0.0 },
                    { value: 3, label: "exact", probability: 0.0 },
                  ],
          };
        }
        if (q.type === "choice") {
          return {
            type: "choice",
            name: q.name,
            choice: q.name === "action" ? "SUPERSEDE" : q.name === "target_idx" ? "E0" : "p1",
            confidence: 0.89,
          };
        }
        return {
          type: "predicate",
          name: q.name,
          probability: 0.91,
        };
      });
      return new Response(JSON.stringify({ id: "dec_test", model: "gpt-6-luna", answers }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    },
  });

  const rel = await mockEngine.scoreRelevance("发布时间", [
    { id: "c1", text: "发布时间改到周五" },
    { id: "c2", text: "今天天气不错" },
  ]);
  assert.equal(capturedBody?.model, "gpt-6-luna");
  assert.equal(rel.fallbackUsed, false);
  assert.equal(rel.scores[0]!.label, "exact");
  assert.ok(rel.scores[0]!.score > 0.9);
  assert.equal(rel.scores[1]!.label, "irrelevant");

  const rec = await mockEngine.classifyReconciliation("发布改到下周一", [
    { id: "clm_old", statement: "发布定在本周五" },
  ]);
  assert.equal(rec.action, "SUPERSEDE");
  assert.equal(rec.targetClaimId, "clm_old");

  const todo = await mockEngine.detectTodo("请周五前把评审文档发给我");
  assert.equal(todo.isTodo, true);
  assert.equal(todo.priority, "p1");

  // 429 fail-safe fallback
  const rateLimitedEngine = new OpenAIDecisionsEngine({
    apiKey: "test-key",
    fetchFn: async () => new Response("rate limited", { status: 429 }),
  });
  const fb = await rateLimitedEngine.detectTodo("记得明天提交待办报告");
  assert.equal(fb.fallbackUsed, true);
  assert.equal(fb.isTodo, true);
  assert.match(fb.fallbackReason ?? "", /429/);
});

test("v0.6 Cognitive Admin REST API & Recall Simulator enforce rings over HTTP", async () => {
  const acp = new MockAcpBackend();
  const runtime = new SessionRuntime({ acp });
  const store = new CognitiveStore(runtime.store.getDatabase());
  const retrieval = new CognitiveRetrievalEngine({
    store,
    auditStore: runtime.audit,
    minDecisionScore: 0.05,
  });
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cog-admin-wiki-"));
  const wikiVault = new GitWikiVault({ rootDir: tmpDir });

  const admin = new AdminHttpServer({
    runtime,
    extraRoutes: [
      createCognitiveAdminRoutes({
        store,
        retrieval,
        wikiVault,
        auditStore: runtime.audit,
      }),
    ],
  });

  try {
    await admin.start();
    const base = admin.getBaseUrl();

    // Create entity
    const entResp = await fetch(`${base}/api/cognitive/entities`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        kind: "project",
        canonicalName: "Apollo",
        aliases: ["阿波罗"],
        ring: "team_shared",
      }),
    });
    assert.equal(entResp.status, 201);
    const { entity } = (await entResp.json()) as { entity: { id: string } };

    // Create owner_private claim
    const claimResp = await fetch(`${base}/api/cognitive/claims`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        category: "decision",
        subjectEntityId: entity.id,
        statement: "Apollo 私有预算上限为 200 万",
        ring: "owner_private",
      }),
    });
    assert.equal(claimResp.status, 201);

    // Simulate external recall -> MUST return 0 items!
    const simExt = await fetch(`${base}/api/cognitive/recall/simulate`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "阿波罗 预算", audience: "external" }),
    });
    assert.equal(simExt.status, 200);
    const extJson = (await simExt.json()) as { items: unknown[] };
    assert.equal(extJson.items.length, 0);

    // Simulate owner_dm recall -> MUST find the claim!
    const simOwner = await fetch(`${base}/api/cognitive/recall/simulate`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: "阿波罗 预算", audience: "owner_dm" }),
    });
    assert.equal(simOwner.status, 200);
    const ownerJson = (await simOwner.json()) as { items: Array<{ claim: { statement: string } }> };
    assert.equal(ownerJson.items.length, 1);
    assert.match(ownerJson.items[0]!.claim.statement, /200 万/);

    // Verify Layer 1 GET /api/audit/retrievals recorded both simulations!
    const auditResp = await fetch(`${base}/api/audit/retrievals?mode=simulate`);
    assert.equal(auditResp.status, 200);
    const auditJson = (await auditResp.json()) as { retrievals: unknown[] };
    assert.equal(auditJson.retrievals.length, 2);

    // Manual wiki PUT + GET
    const wikiPut = await fetch(`${base}/api/cognitive/wiki/projects/apollo`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        markdown: "---\ntitle: Apollo\nring: team_shared\nhuman_locked: true\n---\n\n## 背景\n核心计划",
      }),
    });
    assert.equal(wikiPut.status, 200);

    // Stats endpoint
    const statsResp = await fetch(`${base}/api/cognitive/stats`);
    assert.equal(statsResp.status, 200);
    const statsJson = (await statsResp.json()) as { stats: { entities: number; wikiPages: number } };
    assert.equal(statsJson.stats.entities, 1);
    assert.equal(statsJson.stats.wikiPages, 1);
  } finally {
    await admin.stop();
    await runtime.stop();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("v0.6 Claim mandatory provenance rejects claim with no evidence", () => {
  const store = new CognitiveStore(":memory:");
  assert.throws(
    () =>
      store.createClaim({
        category: "fact",
        statement: "无来源的幻觉事实",
        ring: "owner_private",
      }),
    /mandatory provenance/
  );
  // Also ensure invalid ring throws RingViolationError
  assert.throws(
    () =>
      store.addEvidence({
        sourceKind: "manual",
        excerpt: "test",
        ring: "invalid_ring" as unknown as "owner_private",
      }),
    RingViolationError
  );
  store.close();
});
