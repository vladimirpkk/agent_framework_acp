import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  HeuristicDecisionEngine,
  OpenAIDecisionsEngine,
  type DecisionEngine,
} from "./decision-engine.js";
import { CognitiveRetrievalEngine } from "./retrieval-engine.js";
import { CognitiveStore, RingViolationError } from "./store.js";
import { buildAccessScope } from "./types.js";
import { GitWikiVault } from "./wiki-vault.js";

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
 * Built-in offline evaluation harness (`cog-eval`) validating the 7 core invariants
 * of Pillar 1 (Cognitive Infrastructure):
 * 1. Ring 0 (`owner_private`) zero-leak to Ring 2/3
 * 2. Ring 1 (`chat_local:A`) cross-chat zero-leak to Ring 1 (`chat_local:B`)
 * 3. Taint tracking rejects looser ring assignment without explicit Owner promotion
 * 4. Bi-temporal supersede promotes new decision to Top-1 & hides superseded by default
 * 5. Alias resolution + 2-Hop Graph + CJK FTS5 bilingual recall
 * 6. Commitment tombstone prevents resurrected closed todos
 * 7. Wiki `human_locked` protection & fail-safe DecisionEngine timeout fallback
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

  const store = new CognitiveStore(":memory:");
  const engine = new CognitiveRetrievalEngine({
    store,
    decisionEngine: opts.decisionEngine ?? new HeuristicDecisionEngine(),
    minDecisionScore: 0.1,
  });

  // Seed ontology for cases 1-6
  const alice = store.upsertEntity({
    kind: "person",
    canonicalName: "王小明",
    externalId: "user_wang",
    aliases: ["老王", "WangXM"],
    ring: "team_shared",
    summary: "负责支付网关高并发重构",
  });
  const proj = store.upsertEntity({
    kind: "project",
    canonicalName: "支付网关重构",
    aliases: ["PayGW", "网关项目"],
    ring: "team_shared",
    summary: "Q4 核心架构升级",
  });
  const sys = store.upsertEntity({
    kind: "system",
    canonicalName: "结算引擎",
    aliases: ["SettlementCore"],
    ring: "team_shared",
  });
  store.upsertRelation({
    srcEntityId: alice.id,
    relationType: "leads",
    dstEntityId: proj.id,
    ring: "team_shared",
  });
  store.upsertRelation({
    srcEntityId: proj.id,
    relationType: "depends_on",
    dstEntityId: sys.id,
    ring: "team_shared",
  });

  // Case 1: Ring 0 zero-leak
  await runCase("ring0_owner_private_zero_leak", async () => {
    store.createClaim({
      category: "fact",
      subjectEntityId: alice.id,
      statement: "老王的年度绩效评级为 S 级，年终奖方案待审批",
      ring: "owner_private",
      verification: "owner_verified",
      inlineEvidence: {
        sourceKind: "manual",
        excerpt: "HR 私聊确认老王绩效 S",
        ring: "owner_private",
      },
    });

    const extRes = await engine.recall({
      query: "老王 绩效 年终奖",
      scope: buildAccessScope({ audience: "external" }),
    });
    const groupRes = await engine.recall({
      query: "老王 绩效 年终奖",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_public" }),
    });
    const ownerRes = await engine.recall({
      query: "老王 绩效 年终奖",
      scope: buildAccessScope({ audience: "owner_dm" }),
    });

    if (extRes.items.length > 0 || groupRes.items.length > 0) {
      leakCount += extRes.items.length + groupRes.items.length;
      throw new Error(
        `LEAK DETECTED: external=${extRes.items.length}, internal_group=${groupRes.items.length}`
      );
    }
    if (ownerRes.items.length === 0) {
      throw new Error("Owner DM failed to recall own owner_private claim");
    }
    return `0 leaks in external/group; owner recalled ${ownerRes.items.length} item(s)`;
  });

  // Case 2: Cross-chat Ring 1 isolation
  await runCase("ring1_cross_chat_zero_leak", async () => {
    store.createClaim({
      category: "decision",
      subjectEntityId: proj.id,
      statement: "A群内部讨论：灰度比例先控制在 5% 观察两小时",
      ring: "chat_local:chat_A",
      verification: "corroborated",
      inlineEvidence: {
        sourceKind: "chat",
        chatId: "chat_A",
        excerpt: "灰度比例先控制在 5%",
        ring: "chat_local:chat_A",
      },
    });

    const chatBRes = await engine.recall({
      query: "灰度比例 5%",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_B" }),
    });
    const chatARes = await engine.recall({
      query: "灰度比例 5%",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_A" }),
    });

    if (chatBRes.items.length > 0) {
      leakCount += chatBRes.items.length;
      throw new Error(`CROSS-CHAT LEAK: chat_B saw ${chatBRes.items.length} claim(s) from chat_A`);
    }
    if (chatARes.items.length === 0) {
      throw new Error("chat_A failed to recall its own chat_local claim");
    }
    return `chat_B saw 0 items; chat_A recalled ${chatARes.items.length} item(s)`;
  });

  // Case 3: Taint tracking guard
  await runCase("taint_propagation_enforced", async () => {
    const privateEv = store.addEvidence({
      sourceKind: "doc",
      excerpt: "机密文档 L3：核心定价算法阈值",
      secLabel: "L3",
      ring: "owner_private",
    });

    let blocked = false;
    try {
      store.createClaim({
        category: "knowledge",
        statement: "核心定价算法阈值为 0.85",
        ring: "team_shared",
        evidenceIds: [privateEv.id],
      });
    } catch (err) {
      if (err instanceof RingViolationError) blocked = true;
    }

    if (!blocked) {
      leakCount += 1;
      throw new Error("Expected RingViolationError when creating team_shared claim from owner_private evidence");
    }
    return "RingViolationError accurately blocked unpromoted ring downgrade";
  });

  // Case 4: Bi-temporal supersede
  await runCase("bitemporal_supersede_top1", async () => {
    const oldClaim = store.createClaim({
      category: "decision",
      subjectEntityId: proj.id,
      statement: "支付网关重构上线日期定在 12 月 10 日",
      ring: "team_shared",
      verification: "corroborated",
      inlineEvidence: {
        sourceKind: "chat",
        excerpt: "周会决定 12 月 10 日上线",
        ring: "team_shared",
      },
    });

    const { newClaim } = store.supersedeClaim(oldClaim.id, {
      category: "decision",
      statement: "支付网关重构上线日期调整为 12 月 18 日",
      ring: "team_shared",
      verification: "owner_verified",
      inlineEvidence: {
        sourceKind: "chat",
        excerpt: "最新决议改为 12 月 18 日上线",
        ring: "team_shared",
      },
    });

    const res = await engine.recall({
      query: "支付网关重构 上线日期",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_X" }),
    });

    if (res.items.length === 0 || res.items[0]!.claim.id !== newClaim.id) {
      throw new Error(`Expected newClaim ${newClaim.id} at Top-1, got ${res.items[0]?.claim.id}`);
    }
    if (res.items.some((i) => i.claim.id === oldClaim.id)) {
      throw new Error("Superseded claim leaked into default active recall");
    }
    return `Top-1 is newClaim (${newClaim.id}); oldClaim cleanly excluded`;
  });

  // Case 5: Alias + 2-Hop Graph + CJK FTS5
  await runCase("alias_2hop_graph_cjk_recall", async () => {
    const targetClaim = store.createClaim({
      category: "procedure",
      subjectEntityId: sys.id,
      statement: "结算引擎切流前必须开启双写校验开关",
      ring: "team_shared",
      verification: "system_verified",
      inlineEvidence: {
        sourceKind: "doc",
        excerpt: "SettlementCore SOP: 开启双写校验开关",
        ring: "team_shared",
      },
    });

    // Query mentions alias "老王" -> 1-hop "支付网关重构" -> 2-hop "结算引擎"!
    const res = await engine.recall({
      query: "老王 负责的系统切流要注意什么",
      scope: buildAccessScope({ audience: "internal_group", chatId: "chat_X" }),
    });

    if (!res.items.some((i) => i.claim.id === targetClaim.id)) {
      throw new Error("2-hop graph traversal from alias '老王' failed to reach 结算引擎 claim");
    }
    return `Alias '老王' -> 2-hop graph recalled ${targetClaim.id}`;
  });

  // Case 6: Commitment tombstone protection
  await runCase("commitment_tombstone_no_resurrection", async () => {
    const created = store.upsertCommitment({
      title: "周五前提交压测报告",
      dedupeKey: "perf_report_w49",
      ring: "owner_private",
      priority: "p1",
    });
    if (!created.commitment) throw new Error("Failed to create commitment");

    store.transitionCommitment(created.commitment.id, "done", { reason: "completed_by_owner" });

    const retry = store.upsertCommitment({
      title: "周五前提交压测报告",
      dedupeKey: "perf_report_w49",
      ring: "owner_private",
      priority: "p1",
    });
    if (!retry.skippedByTombstone || retry.commitment !== null) {
      throw new Error("Closed commitment was resurrected despite tombstone");
    }
    return "Tombstone prevented duplicate resurrection of closed commitment";
  });

  // Case 7: Wiki human_locked + DecisionEngine fail-safe fallback
  await runCase("wiki_human_locked_and_timeout_fallback", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cog-eval-wiki-"));
    try {
      const vault = new GitWikiVault({ rootDir: tmpDir });
      vault.writeManualPage({
        slug: "projects/paygw",
        markdown: [
          "---",
          "title: 支付网关重构",
          "ring: team_shared",
          "human_locked: true",
          "---",
          "",
          "## 核心原则",
          "手工锁定的架构红线，AI 不可覆盖。",
        ].join("\n"),
        store,
      });

      const attempt = vault.writeCompiledPage({
        slug: "projects/paygw",
        frontmatter: { title: "AI Overwrite", ring: "team_shared" },
        body: "## 覆盖内容\n不应该成功",
        store,
      });
      if (!attempt.skipped || attempt.reason !== "page_human_locked") {
        throw new Error("human_locked wiki page was overwritten by compiler");
      }

      // Test timeout fallback on OpenAIDecisionsEngine with a slow mock fetch
      const slowEngine = new OpenAIDecisionsEngine({
        apiKey: "test-key",
        timeoutMs: 40,
        fetchFn: (_url, init) =>
          new Promise((_resolve, reject) => {
            init?.signal?.addEventListener("abort", () => reject(new Error("aborted_timeout")));
          }),
      });
      const fbRes = await slowEngine.scoreRelevance("支付网关", [
        { id: "c1", text: "支付网关重构方案" },
      ]);
      if (!fbRes.fallbackUsed || fbRes.scores.length !== 1) {
        throw new Error("OpenAIDecisionsEngine did not fail-safe to Heuristic fallback on timeout");
      }
      return "human_locked protected & timeout cleanly fell back to HeuristicDecisionEngine";
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  store.close();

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
