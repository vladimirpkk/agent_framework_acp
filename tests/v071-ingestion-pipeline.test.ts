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
} from "../src/kernel/index.js";
import {
  AcpTextCompleter,
  GitWikiVault,
  InboxStore,
  IngestionPipeline,
  LlmSignalExtractor,
  LocalMarkdownFetcher,
  MemoryStore,
  TaskStore,
  WikiStore,
  buildAccessScope,
  createCognitiveAdminRoutes,
  parseIngestionPolicyYaml,
} from "../src/presets/cognitive-memory/index.js";

class CapturingMockAcpBackend implements AcpBackend {
  lastInput?: AcpTurnInput;
  callCount = 0;
  replyText = "{}";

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
    this.callCount += 1;
    this.lastInput = input;
    return { stopReason: "end_turn", assistantText: this.replyText, cancelled: false };
  }

  async shutdown(): Promise<void> {}
}

test("v0.7.1 AcpTextCompleter enforces isolated ingest lane, auto_deny permissions, and cleans up ephemeral session", async () => {
  const acp = new CapturingMockAcpBackend();
  acp.replyText = JSON.stringify({
    memories: [{ kind: "fact", subject: "PayGW", content: "灰度比例调整为 10%" }],
  });
  const runtime = new SessionRuntime({ acp, lanes: { default: 4, ingest: 1 } });

  const completer = new AcpTextCompleter({
    runtime,
    workerId: "codex-extractor",
    lane: "ingest",
  });

  const out = await completer.complete({
    system: "Extract JSON only",
    user: "群里决定把 PayGW 灰度比例调整为 10%",
    jsonMode: true,
  });

  assert.match(out, /灰度比例调整为 10%/);
  assert.ok(acp.lastInput);
  assert.equal(acp.lastInput.session.agent, "codex-extractor");
  assert.equal(acp.lastInput.session.lane, "ingest");
  assert.ok(acp.lastInput.session.sessionKey.startsWith("ingest:codex-extractor:"));
  assert.ok(acp.lastInput.permissionEvaluator);
  assert.equal(
    acp.lastInput.permissionEvaluator({
      workerId: "codex-extractor",
      acpSessionId: "s1",
      sessionKey: acp.lastInput.session.sessionKey,
      traceId: "t1",
      session: acp.lastInput.session,
      toolTitle: "run_shell_command",
      options: [],
    }),
    "auto_deny"
  );

  // Ephemeral session row MUST be cleaned up after completion!
  assert.equal(runtime.store.listSessions(50).length, 0);
  await runtime.stop();
});

test("v0.7.1 IngestionPipeline handles manual commands (/remember /rule /todo /forget /ingest) with 0 LLM calls", async () => {
  const acp = new CapturingMockAcpBackend();
  const runtime = new SessionRuntime({ acp });
  const db = runtime.store.getDatabase();
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "v071-ingest-"));
  const wikiVault = new GitWikiVault({ rootDir: path.join(tmpDir, "wiki") });

  const sampleMd = path.join(tmpDir, "search-arch.md");
  fs.writeFileSync(
    sampleMd,
    [
      "---",
      "title: 检索架构手册",
      "ring: team_shared",
      "---",
      "",
      "## 核心链路",
      "先过 4 环 SQL 过滤，再跑 FTS5 和 gpt-6-luna 精排。",
    ].join("\n"),
    "utf8"
  );

  const pipeline = new IngestionPipeline({
    db,
    wiki,
    wikiVault,
    memories,
    tasks,
    inbox,
    fetchers: [new LocalMarkdownFetcher({ allowedRoots: [tmpDir] })],
  });

  try {
    // 1. /remember with --team and [subject|alias]
    const r1 = await pipeline.ingestCommand("/remember --team [王小明|老王] 负责结算引擎核心链路");
    assert.equal(r1?.memoriesAdded.length, 1);
    const teamScope = buildAccessScope({ audience: "internal_group" });
    const found = await memories.recall({ query: "老王 结算引擎", scope: teamScope, minDecisionScore: 0.1 });
    assert.equal(found.items.length, 1);
    assert.equal(found.items[0]!.memory.ring, "team_shared");

    // 2. /rule
    const r2 = await pipeline.ingestCommand("/rule 汇报先写结论再贴证据");
    assert.equal(r2?.memoriesAdded.length, 1);

    // 3. /todo
    const r3 = await pipeline.ingestCommand("/todo --p1 --cat=prd_review 周五前评审搜索改版 PRD");
    assert.equal(r3?.tasksCreated.length, 1);
    const taskList = tasks.list({ category: "prd_review" }, buildAccessScope({ audience: "owner_dm" }));
    assert.equal(taskList.length, 1);
    assert.equal(taskList[0]!.priority, "p1");

    // 4. /ingest local .md file (first run indexes, second unchanged run skips!)
    const r4 = await pipeline.ingestCommand(`/ingest ${sampleMd}`);
    assert.equal(r4?.wikiUpdatedSlug, "topics/search-arch");
    const r4Repeat = await pipeline.ingestCommand(`/ingest ${sampleMd}`);
    assert.equal(r4Repeat?.skippedReason, "unchanged");

    // 5. /forget retracts matching memory
    const r5 = await pipeline.ingestCommand("/forget 老王 结算引擎");
    assert.equal(r5?.memoriesRetracted.length, 1);
    const afterForget = await memories.recall({ query: "老王 结算引擎", scope: teamScope, minDecisionScore: 0.1 });
    assert.equal(afterForget.items.length, 0);

    // Zero ACP calls made for manual commands!
    assert.equal(acp.callCount, 0);
  } finally {
    await runtime.stop();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("v0.7.1 IngestionPipeline filters noise, enforces Inbox review for rules/tasks/conflicts, and auto-commits on resolve", async () => {
  const acp = new CapturingMockAcpBackend();
  const runtime = new SessionRuntime({ acp, lanes: { default: 2, ingest: 1 } });
  const db = runtime.store.getDatabase();
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);

  const completer = new AcpTextCompleter({ runtime, workerId: "codex-extractor" });
  const extractor = new LlmSignalExtractor(completer);
  const policy = parseIngestionPolicyYaml(`
manualCommands: auto_commit
autoFacts: auto_commit
autoPreferences: review_in_inbox
autoTasks: review_in_inbox
wikiUpdates: auto_commit
supersedeConfidenceThreshold: 0.75
`);

  const pipeline = new IngestionPipeline({
    db,
    wiki,
    memories,
    tasks,
    inbox,
    extractor,
    policy,
    auditStore: runtime.audit,
  });

  try {
    // 1. Noise filler skipped at Stage 1 with 0 LLM calls
  const noise = await pipeline.ingest({
    sourceType: "conversation",
    sourceId: "msg:noise:1",
    sourceRef: "msg:chat1:1",
    chatId: "chat1",
    text: "收到！+1",
  });
  assert.equal(noise.skippedReason, "noise");
  assert.equal(acp.callCount, 0);

  // 2. Passive conversation extracts 1 fact + 1 preference + 1 task
  acp.replyText = [
    "```json",
    JSON.stringify({
      memories: [
        { kind: "fact", subject: "检索服务", content: "检索服务上线定在 12 月 10 日" },
        { kind: "preference", content: "在外部群不要直接暴露内部代号" },
      ],
      tasks: [
        { title: "周五前提交检索压测报告", detail: "群里提醒周五前同步压测数据", category: "ops" },
      ],
    }),
    "```",
  ].join("\n");

  const res = await pipeline.ingest({
    sourceType: "conversation",
    sourceId: "msg:batch:100",
    sourceRef: "msg:chat1:100",
    chatId: "chat1",
    text: "大家注意：检索服务上线定在 12 月 10 日；另外记得周五前提交检索压测报告；外部群别提内部代号",
  });

  // Fact auto-committed, while preference & task went to Inbox for Owner approval!
  assert.equal(res.memoriesAdded.length, 1);
  assert.equal(res.tasksCreated.length, 0);
  assert.equal(res.inboxCreated.length, 2);

  // Repeat identical sourceId -> zero-cost checkpoint skip (acp.callCount stays 1!)
  const repeat = await pipeline.ingest({
    sourceType: "conversation",
    sourceId: "msg:batch:100",
    sourceRef: "msg:chat1:100",
    chatId: "chat1",
    text: "大家注意：检索服务上线定在 12 月 10 日；另外记得周五前提交检索压测报告；外部群别提内部代号",
  });
  assert.equal(repeat.skippedReason, "unchanged");
  assert.equal(acp.callCount, 1);

  // Owner approves preference + approves task in Inbox -> automatically committed!
  const ownerScope = buildAccessScope({ audience: "owner_dm", chatId: "chat1" });
  const pending = inbox.list({ status: "pending" }, ownerScope);
  assert.equal(pending.length, 2);
  for (const item of pending) {
    const action = String(item.payload.ingestionAction);
    await inbox.resolve(item.id, {
      chosenOptionId: action === "approve_memory" ? "approve_memory" : "approve_task",
      respondedBy: "owner",
    });
  }

  assert.equal(memories.list({ kind: "preference" }, ownerScope).length, 1);
  assert.equal(tasks.list({}, ownerScope).length, 1);

  // 3. Conflicting fact -> creates memory_conflict Inbox card -> use_new supersedes old!
  acp.replyText = JSON.stringify({
    memories: [{ kind: "fact", subject: "检索服务", content: "检索服务上线定在 12 月 20 日" }],
  });
  const conflictRes = await pipeline.ingest({
    sourceType: "conversation",
    sourceId: "msg:batch:101",
    sourceRef: "msg:chat1:101",
    chatId: "chat1",
    text: "检索服务上线定在 12 月 20 日",
  });
  assert.equal(conflictRes.inboxCreated.length, 1);
  const conflictInbox = inbox.get(conflictRes.inboxCreated[0]!, ownerScope);
  assert.equal(conflictInbox?.kind, "memory_conflict");

  await inbox.resolve(conflictInbox!.id, { chosenOptionId: "use_new", respondedBy: "owner" });
  const activeFacts = memories.list({ kind: "fact", status: "active" }, ownerScope);
  assert.equal(activeFacts.length, 1);
  assert.match(activeFacts[0]!.content, /12 月 20 日/);
  } finally {
    await runtime.stop();
  }
});

test("v0.7.1 Admin REST exposes POST /api/cognitive/command and POST /api/cognitive/ingest", async () => {
  const acp = new CapturingMockAcpBackend();
  const runtime = new SessionRuntime({ acp });
  const db = runtime.store.getDatabase();
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);
  const ingestion = new IngestionPipeline({ db, wiki, memories, tasks, inbox });

  const admin = new AdminHttpServer({
    runtime,
    extraRoutes: [createCognitiveAdminRoutes({ wiki, memories, tasks, inbox, ingestion })],
  });

  try {
    await admin.start();
    const base = admin.getBaseUrl();

    const resp = await fetch(`${base}/api/cognitive/command`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ text: "/remember --team 发布前必须跑通单测" }),
    });
    assert.equal(resp.status, 200);
    const json = (await resp.json()) as { report: { memoriesAdded: string[] } };
    assert.equal(json.report.memoriesAdded.length, 1);
  } finally {
    await admin.stop();
    await runtime.stop();
  }
});

test("v0.7.3 IngestionPipeline enforces default-deny documentTaskAllowlist for Wiki/Doc sources", async () => {
  const acp = new CapturingMockAcpBackend();
  // Even if LLM ignores the prompt hint and returns tasks OR preferences from a document,
  // pipeline MUST drop document preferences and drop document tasks unless allowlisted!
  acp.replyText = JSON.stringify({
    memories: [
      { kind: "fact", subject: "周度需求", content: "新增 2 个检索优化项" },
      { kind: "preference", subject: "文章作者", content: "他喜欢用 Mac mini 记录生活" },
    ],
    tasks: [{ title: "修复检索排序回归", detail: "来源文档待办", category: "bugfix", priority: "p1" }],
    wikiPage: { slug: "topics/doc-gate", title: "测试文档", body: "## 概况\n正文内容。" },
  });

  const runtime = new SessionRuntime({ acp });
  const db = runtime.store.getDatabase();
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);

  const policy = parseIngestionPolicyYaml(`
autoTasks: review_in_inbox
documentTaskAllowlist:
  - "https://example.com/wiki/ALLOW_TOKEN_1"
  - "*行动项*"
`);
  assert.deepEqual(policy.documentTaskAllowlist, [
    "https://example.com/wiki/ALLOW_TOKEN_1",
    "*行动项*",
  ]);

  const extractor = new LlmSignalExtractor(
    new AcpTextCompleter({ runtime, workerId: "codex-extractor", lane: "ingest" })
  );
  const ingestion = new IngestionPipeline({
    db,
    wiki,
    memories,
    tasks,
    inbox,
    extractor,
    policy,
  });

  try {
    // 1. Unallowlisted document -> wiki + memory saved, tasks strictly blocked (0 tasks, 0 inbox)!
    const blocked = await ingestion.ingest({
      sourceType: "document",
      sourceId: "doc:blocked-1",
      sourceRef: "https://example.com/wiki/NOT_ALLOWED",
      title: "历史方案归档",
      ring: "owner_private",
      text: "需要跟进修复检索排序回归",
    });
    assert.equal(blocked.memoriesAdded.length, 1);
    assert.equal(blocked.wikiUpdatedSlug, "topics/doc-gate");
    assert.equal(blocked.tasksCreated.length, 0);
    assert.equal(blocked.inboxCreated.length, 0);
    assert.match(JSON.stringify(acp.lastInput!.prompt), /TaskExtraction: DISABLED/);

    // 2. Allowlisted by URL token -> tasks extracted into Inbox!
    const allowedByUrl = await ingestion.ingest({
      sourceType: "document",
      sourceId: "doc:allowed-1",
      sourceRef: "https://example.com/wiki/ALLOW_TOKEN_1?from=copy",
      title: "普通标题",
      ring: "owner_private",
      text: "需要跟进修复检索排序回归",
    });
    assert.equal(allowedByUrl.inboxCreated.length, 1);
    assert.doesNotMatch(JSON.stringify(acp.lastInput!.prompt), /TaskExtraction: DISABLED/);

    // 3. Allowlisted by title glob (*行动项*) -> tasks extracted into Inbox!
    const allowedByGlob = await ingestion.ingest({
      sourceType: "document",
      sourceId: "doc:allowed-2",
      sourceRef: "https://example.com/wiki/OTHER_TOKEN",
      title: "Q4 重点行动项清单",
      ring: "owner_private",
      text: "需要跟进修复检索排序回归",
    });
    assert.equal(allowedByGlob.inboxCreated.length, 1);

    // 4. Non-document source (conversation) is unaffected by document allowlist & document preference gate!
    const chatRes = await ingestion.ingest({
      sourceType: "conversation",
      sourceId: "chat:c1:1",
      sourceRef: "chat:c1",
      chatId: "c1",
      ring: "owner_private",
      text: "请你明天前帮忙修复检索排序回归",
    });
    assert.equal(chatRes.inboxCreated.length, 2); // 1 preference + 1 task
  } finally {
    await runtime.stop();
  }
});

test("v0.7.4 Task Reconcile merges duplicate pending Inbox cards & appends progress to active Tasks, and documentFactMemories=ignore keeps tech specs in Wiki", async () => {
  const acp = new CapturingMockAcpBackend();
  const runtime = new SessionRuntime({ acp, lanes: { ingest: 1 } });
  const db = runtime.store.getDatabase();
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);
  const extractor = new LlmSignalExtractor(
    new AcpTextCompleter({ runtime, workerId: "codex-extractor", lane: "ingest" })
  );

  const policy = parseIngestionPolicyYaml(`
manualCommands: auto_commit
autoFacts: auto_commit
documentFactMemories: ignore
autoPreferences: review_in_inbox
autoTasks: review_in_inbox
wikiUpdates: auto_commit
documentTaskAllowlist: []
`);

  const ingestion = new IngestionPipeline({
    db,
    wiki,
    memories,
    tasks,
    inbox,
    extractor,
    policy,
  });

  try {
    // 1. Document with documentFactMemories: ignore -> Wiki + person_note saved, tech fact skipped!
    acp.replyText = JSON.stringify({
      memories: [
        { kind: "fact", subject: "TCC", content: "功能上线后通过 TCC 控制权限开关" },
        { kind: "person_note", subject: "Alice", content: "Alice 负责审核模块研发" },
      ],
      wikiPage: {
        slug: "topics/tcc-design",
        title: "TCC 权限开关方案",
        summary: "技术方案",
        body: "## 方案\n通过 TCC 控制开关。",
      },
    });
    const docRes = await ingestion.ingest({
      sourceType: "document",
      sourceId: "doc:tech-spec-1",
      sourceRef: "https://example.com/docx/TechSpec001",
      title: "TCC 权限开关技术方案",
      ring: "owner_private",
      text: "技术方案正文：通过 TCC 控制权限开关，Alice 负责审核模块研发。",
    });
    assert.equal(docRes.wikiUpdatedSlug, "topics/tcc-design");
    assert.equal(docRes.memoriesAdded.length, 1);

    // 2. First conversation message creates 1 pending Inbox approval card
    acp.replyText = JSON.stringify({
      tasks: [
        {
          title: "请跟进更新泰国中小企业费用减免排查文档",
          detail: "需要补充根因和修复方案。文档：https://example.com/wiki/WikiToken123456 MR 988",
          category: "general",
          priority: "p1",
        },
      ],
    });
    const r1 = await ingestion.ingest({
      sourceType: "conversation",
      sourceId: "chat:dm1:m1",
      sourceRef: "msg:dm1:m1",
      chatId: "dm1",
      ring: "chat_local:dm1",
      text: "请帮我更新下排查文档的根因和修复方案",
    });
    assert.equal(r1.inboxCreated.length, 1);

    // 3. Follow-up message rephrases title ("SME" vs "中小企业") but shares wiki token + MR 988 -> MUST merge into existing pending Inbox card!
    acp.replyText = JSON.stringify({
      tasks: [
        {
          title: "跟进补充泰国 SME 费用减免根因与修复方案",
          detail: "请跟进核对 MR 988 回归结果并补充说明。文档：https://example.com/wiki/WikiToken123456",
          category: "general",
          priority: "p1",
        },
      ],
    });
    const r2 = await ingestion.ingest({
      sourceType: "conversation",
      sourceId: "chat:dm1:m2",
      sourceRef: "msg:dm1:m2",
      chatId: "dm1",
      ring: "chat_local:dm1",
      text: "顺便核对一下 MR 988 回归结果写进文档",
    });
    assert.equal(r2.inboxCreated.length, 0);
    const pendingAfterR2 = inbox.listPendingInternal({ chatId: "dm1" });
    assert.equal(pendingAfterR2.length, 1);
    assert.match(pendingAfterR2[0]!.summary, /核对 MR 988 回归结果/);

    // 4. Approve the pending card -> creates 1 active Task; subsequent update appends to task.runLog!
    await inbox.resolve(pendingAfterR2[0]!.id, { chosenOptionId: "approve_task", respondedBy: "owner" });
    const activeTasks = tasks.listActiveInternal({ chatId: "dm1" });
    assert.equal(activeTasks.length, 1);

    acp.replyText = JSON.stringify({
      tasks: [
        {
          title: "请跟进复核泰国 SME 文档并确认发布",
          detail: "请跟进最终复核文档 https://example.com/wiki/WikiToken123456",
          category: "general",
          priority: "p1",
        },
      ],
    });
    const r3 = await ingestion.ingest({
      sourceType: "conversation",
      sourceId: "chat:dm1:m3",
      sourceRef: "msg:dm1:m3",
      chatId: "dm1",
      ring: "chat_local:dm1",
      text: "请最终复核一下文档内容",
    });
    assert.equal(r3.inboxCreated.length, 0);
    assert.equal(r3.tasksCreated.length, 0);
    assert.deepEqual(r3.tasksUpdated, [activeTasks[0]!.id]);
    const updatedTask = tasks.getByIdInternal(activeTasks[0]!.id)!;
    assert.ok(
      updatedTask.runLog.some((e) => e.event === "progress_update" && e.detail.includes("msg:dm1:m3")),
      "Expected progress_update entry in task.runLog"
    );
  } finally {
    await runtime.stop();
  }
});
