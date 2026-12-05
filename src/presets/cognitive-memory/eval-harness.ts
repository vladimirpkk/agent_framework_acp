import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  HeuristicDecisionEngine,
  OpenAIDecisionsEngine,
  type DecisionEngine,
} from "./decision-engine.js";
import { InboxStore } from "./inbox-store.js";
import { MemoryStore } from "./memory-store.js";
import { RingViolationError, buildAccessScope } from "./security.js";
import { TaskRunner, type TaskExecutionStrategy } from "./task-runner.js";
import { TaskStore } from "./task-store.js";
import { GitWikiVault, WikiStore } from "./wiki-store.js";

export interface CognitiveEvalCaseResult {
  name: string;
  passed: boolean;
  detail: string;
  durationMs: number;
}

export interface CognitiveEvalReport {
  passed: boolean;
  totalCases: number;
  passedCases: number;
  failedCases: number;
  leakCount: number;
  cases: CognitiveEvalCaseResult[];
}

/**
 * 7-invariant offline evaluation benchmark covering all 4 clean blocks:
 * 1. Ring 0 (`owner_private`) zero-leak to Ring 2/3
 * 2. Ring 1 (`chat_local:A`) cross-chat zero-leak to Ring 1 (`chat_local:B`)
 * 3. Taint violation guard on looser ring writes
 * 4. Bi-temporal memory supersede puts new decision at Top-1
 * 5. Wiki `human_locked` protection & section-level ring isolation
 * 6. End-to-end 3 work-task scenarios: auto->MR->thread-CR->Inbox-Merge, redirect+ignore, handoff
 * 7. DecisionEngine fail-safe timeout fallback
 */
export async function runCognitiveEval(opts: {
  decisionEngine?: DecisionEngine;
} = {}): Promise<CognitiveEvalReport> {
  const cases: CognitiveEvalCaseResult[] = [];
  let leakCount = 0;

  const runCase = async (name: string, fn: () => Promise<string>) => {
    const t0 = Date.now();
    try {
      const detail = await fn();
      cases.push({ name, passed: true, detail, durationMs: Date.now() - t0 });
    } catch (err) {
      cases.push({
        name,
        passed: false,
        detail: err instanceof Error ? err.message : String(err),
        durationMs: Date.now() - t0,
      });
    }
  };

  const db = new DatabaseSync(":memory:");
  const wiki = new WikiStore(db);
  const memories = new MemoryStore(db);
  const tasks = new TaskStore(db);
  const inbox = new InboxStore(db);
  const dec = opts.decisionEngine ?? new HeuristicDecisionEngine();

  // Case 1: Ring 0 zero-leak
  await runCase("ring0_owner_private_zero_leak", async () => {
    memories.add({
      kind: "person_note",
      subject: "王小明",
      aliases: ["老王"],
      content: "老王的年度绩效评级为 S 级，年终奖方案待审批",
      ring: "owner_private",
      verification: "owner_verified",
      sourceRef: "manual:hr_dm",
    });

    const ext = await memories.recall({
      query: "老王 绩效 年终奖",
      scope: buildAccessScope({ audience: "external" }),
      decisionEngine: dec,
      minDecisionScore: 0.1,
    });
    const grp = await memories.recall({
      query: "老王 绩效 年终奖",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_pub" }),
      decisionEngine: dec,
      minDecisionScore: 0.1,
    });
    const owner = await memories.recall({
      query: "老王 绩效 年终奖",
      scope: buildAccessScope({ audience: "owner_dm" }),
      decisionEngine: dec,
      minDecisionScore: 0.1,
    });

    if (ext.items.length > 0 || grp.items.length > 0) {
      leakCount += ext.items.length + grp.items.length;
      throw new Error(`LEAK: external=${ext.items.length} group=${grp.items.length}`);
    }
    if (owner.items.length === 0) throw new Error("Owner DM failed to recall own private memory");
    return `0 leaks; owner recalled ${owner.items.length} item(s)`;
  });

  // Case 2: Cross-chat Ring 1 isolation
  await runCase("ring1_cross_chat_zero_leak", async () => {
    memories.add({
      kind: "fact",
      subject: "支付网关重构",
      content: "A群内部讨论：灰度比例先控制在 5% 观察两小时",
      ring: "chat_local:chat_A",
      verification: "corroborated",
      sourceRef: "msg:chat_A:101",
    });

    const chatB = await memories.recall({
      query: "灰度比例 5%",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_B" }),
      decisionEngine: dec,
      minDecisionScore: 0.1,
    });
    const chatA = await memories.recall({
      query: "灰度比例 5%",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_A" }),
      decisionEngine: dec,
      minDecisionScore: 0.1,
    });

    if (chatB.items.length > 0) {
      leakCount += chatB.items.length;
      throw new Error(`CROSS-CHAT LEAK: chat_B saw ${chatB.items.length} item(s)`);
    }
    if (chatA.items.length === 0) throw new Error("chat_A failed to recall own local memory");
    return `chat_B=0; chat_A=${chatA.items.length}`;
  });

  // Case 3: Taint propagation guard
  await runCase("taint_propagation_enforced", async () => {
    let blocked = false;
    try {
      memories.add({
        kind: "fact",
        content: "核心定价算法阈值 0.85",
        ring: "team_shared",
        sourceRing: "owner_private",
        sourceRef: "doc:l3_pricing",
      });
    } catch (err) {
      if (err instanceof RingViolationError) blocked = true;
    }
    if (!blocked) {
      leakCount += 1;
      throw new Error("Taint violation was not rejected");
    }
    return "RingViolationError accurately blocked unpromoted ring downgrade";
  });

  // Case 4: Bi-temporal supersede Top-1
  await runCase("bitemporal_supersede_top1", async () => {
    const oldMem = memories.add({
      kind: "fact",
      subject: "支付网关重构",
      aliases: ["PayGW"],
      content: "支付网关重构上线日期定在 12 月 10 日",
      ring: "team_shared",
      sourceRef: "msg:meeting_1",
    });
    const { newItem } = memories.supersede(oldMem.id, {
      kind: "fact",
      content: "支付网关重构上线日期调整为 12 月 18 日",
      ring: "team_shared",
      verification: "owner_verified",
      sourceRef: "msg:meeting_2",
    });

    const res = await memories.recall({
      query: "PayGW 上线日期",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_X" }),
      decisionEngine: dec,
      minDecisionScore: 0.1,
    });
    if (res.items.length === 0 || res.items[0]!.memory.id !== newItem.id) {
      throw new Error(`Expected ${newItem.id} at Top-1, got ${res.items[0]?.memory.id}`);
    }
    if (res.items.some((i) => i.memory.id === oldMem.id)) {
      throw new Error("Superseded memory leaked into default active recall");
    }
    return `Top-1 is ${newItem.id}; superseded old memory excluded`;
  });

  // Case 5: Wiki human_locked + section ring isolation
  await runCase("wiki_human_locked_and_section_ring", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cog-eval-wiki-"));
    try {
      const vault = new GitWikiVault({ rootDir: tmpDir });
      vault.writeManualPage({
        slug: "systems/retrieval",
        markdown: [
          "---",
          "title: 知识检索系统",
          "ring: team_shared",
          "human_locked: true",
          "---",
          "",
          "## 负责人",
          "检索链路负责人：张三；网关负责人：李四。",
          "",
          "## 私有排障笔记",
          "<!-- ring:owner_private -->",
          "内部临时应急密码说明。",
        ].join("\n"),
        store: wiki,
      });

      const attempt = vault.writeCompiledPage({
        slug: "systems/retrieval",
        frontmatter: { title: "AI Overwrite", ring: "team_shared" },
        body: "## 覆盖\n不应覆盖",
        store: wiki,
      });
      if (!attempt.skipped) throw new Error("human_locked page was overwritten");

      const teamView = wiki.getPage("systems/retrieval", buildAccessScope({ audience: "internal_group" }));
      if (teamView.sections.length !== 1) {
        leakCount += 1;
        throw new Error(`Expected 1 team_shared section, got ${teamView.sections.length}`);
      }
      return "human_locked protected & owner_private section hidden from team_shared";
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  // Case 6: 3 real work-task scenarios (MR+thread CR+Inbox Merge / Redirect ignore / Handoff)
  await runCase("three_real_task_scenarios_e2e", async () => {
    const bugfixStrategy: TaskExecutionStrategy = {
      name: "agent_bugfix",
      defaultExecutor: "agent",
      async execute() {
        return {
          kind: "waiting_external",
          waitReason: "mr_opened_awaiting_cr",
          artifacts: { mrUrl: "https://code.example.com/mr/101" },
        };
      },
      async onEvent(_task, event) {
        if (event.source === "thread_reply" && event.kind === "cr_approved") {
          return {
            kind: "waiting_inbox",
            inboxRequest: {
              kind: "merge_ready",
              title: "MR !101 已通过 CR，请确认 Merge",
              summary: "原话题已收到负责人 LGTM",
              options: [{ id: "merged", label: "已完成 Merge" }],
            },
          };
        }
        if (event.source === "inbox_resolved" && event.kind === "merged") {
          return { kind: "completed", summary: "Merged by Owner" };
        }
        return { kind: "waiting_external", waitReason: "still_waiting" };
      },
    };

    const runner = new TaskRunner({
      tasks,
      inbox,
      decisionEngine: dec,
      strategies: [bugfixStrategy],
      policy: {
        defaultStrategyChain: ["ask_owner", "human_only"],
        rules: [
          {
            name: "knowledge_bug_auto",
            match: { categories: ["knowledge_bug"] },
            strategyChain: ["agent_bugfix", "human_only"],
          },
        ],
      },
    });

    // Scenario 1: bug -> MR -> real-time thread CR approved -> Inbox merge card -> done + tombstone
    const { task: t1 } = tasks.upsert({
      title: "修复检索漏图 Bug",
      detail: "已定位 LogID=123 导致图片片段丢失",
      category: "knowledge_bug",
      priority: "p1",
      chatId: "chat_rd",
      threadRef: "chat_rd:msg_root_1",
      dedupeKey: "bug_img_123",
      ring: "chat_local:chat_rd",
    });
    if (!t1) throw new Error("Failed to create scenario 1 task");

    const afterRun = await runner.runTask(t1.id);
    if (afterRun?.status !== "waiting_external") throw new Error(`Expected waiting_external, got ${afterRun?.status}`);

    // Reviewer approves directly in original chat thread!
    await runner.dispatchEvent({
      eventId: "ev_thread_lgtm_1",
      source: "thread_reply",
      threadRef: "chat_rd:msg_root_1",
      kind: "cr_approved",
    });
    const pendingInbox = inbox.list({ status: "pending", parentTaskId: t1.id }, buildAccessScope({ audience: "owner_dm" }));
    if (pendingInbox.length !== 1 || pendingInbox[0]!.kind !== "merge_ready") {
      throw new Error("Expected 1 merge_ready Inbox item after thread CR approval");
    }

    // Owner clicks Merge on Inbox card -> automatically wakes & closes Task!
    await inbox.resolve(pendingInbox[0]!.id, { chosenOptionId: "merged", respondedBy: "owner" });
    const finalT1 = tasks.getByIdInternal(t1.id);
    if (finalT1?.status !== "done") throw new Error(`Expected task done after merge, got ${finalT1?.status}`);

    // Tombstone blocks duplicate resurrection
    const dup = tasks.upsert({
      title: "修复检索漏图 Bug",
      dedupeKey: "bug_img_123",
      ring: "chat_local:chat_rd",
    });
    if (dup.skippedReason !== "tombstoned") throw new Error("Tombstone did not block duplicate task");

    // Scenario 2: non-knowledge redirect -> markSourceIgnored prevents passive extraction
    tasks.markSourceIgnored("msg:chat_rd:202", "redirected_to_gateway_owner");
    const ignoredAttempt = tasks.upsert({
      title: "网关超时问题",
      sourceRef: "msg:chat_rd:202",
      ring: "chat_local:chat_rd",
    });
    if (ignoredAttempt.skippedReason !== "triaged_ignored") {
      throw new Error("triaged_ignored did not suppress redirected non-task message");
    }

    // Scenario 3: dynamic assessor flags cannot_do (e.g. HR/salary) -> stays clean single human task
    const { task: t3 } = tasks.upsert({
      title: "绩效沟通与审批签字",
      category: "knowledge_bug",
      ring: "owner_private",
    });
    if (!t3) throw new Error("Failed to create scenario 3 task");
    const t3After = await runner.runTask(t3.id);
    if (t3After?.executor !== "human") {
      throw new Error(`Expected dynamic downgrade to human, got ${t3After?.executor}`);
    }

    return "All 3 scenarios passed cleanly (MR+thread+Inbox close, redirect ignore, dynamic human downgrade)";
  });

  // Case 7: DecisionEngine timeout fallback
  await runCase("decisions_api_timeout_fallback", async () => {
    const slow = new OpenAIDecisionsEngine({
      apiKey: "test-key",
      timeoutMs: 30,
      fetchFn: (_u, init) =>
        new Promise((_res, rej) => {
          init?.signal?.addEventListener("abort", () => rej(new Error("timeout")));
        }),
    });
    const r = await slow.scoreRelevance("支付网关", [{ id: "m1", text: "支付网关上线时间" }]);
    if (!r.fallbackUsed || r.scores.length !== 1) throw new Error("Timeout did not fall back");
    return "OpenAIDecisionsEngine cleanly fell back to HeuristicDecisionEngine on timeout";
  });

  db.close();
  const passedCases = cases.filter((c) => c.passed).length;
  return {
    passed: passedCases === cases.length && leakCount === 0,
    totalCases: cases.length,
    passedCases,
    failedCases: cases.length - passedCases,
    leakCount,
    cases,
  };
}
