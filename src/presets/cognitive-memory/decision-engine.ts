import { tokenizeForFts } from "./text-index.js";

// -------------------- Pluggable Decision Engine Contract --------------------

export interface RelevanceCandidate {
  id: string;
  text: string;
  meta?: string;
}

export interface RelevanceCandidateScore {
  id: string;
  score: number;
  label: "irrelevant" | "weak" | "relevant" | "exact";
  confidence: number;
}

export interface RelevanceScoreResult {
  scores: RelevanceCandidateScore[];
  fallbackUsed: boolean;
  fallbackReason?: string;
  latencyMs: number;
  model: string;
}

export interface CoverageCandidate {
  id: string;
  heading: string;
  preview: string;
}

export interface CoverageSelectResult {
  selectedIds: string[];
  probabilities: Record<string, number>;
  fallbackUsed: boolean;
  fallbackReason?: string;
  latencyMs: number;
  model: string;
}

export type ReconciliationAction = "NOOP" | "APPEND" | "SUPERSEDE" | "CONFLICT" | "RETRACT";

export interface ReconciliationDecision {
  action: ReconciliationAction;
  targetId?: string;
  confidence: number;
  fallbackUsed: boolean;
  fallbackReason?: string;
  latencyMs: number;
  model: string;
}

export type TaskFeasibilityVerdict = "executable" | "need_info" | "prep_only" | "cannot_do";

export interface TaskFeasibilityResult {
  verdict: TaskFeasibilityVerdict;
  confidence: number;
  reason?: string;
  fallbackUsed: boolean;
  fallbackReason?: string;
  latencyMs: number;
  model: string;
}

export interface TodoDetectResult {
  isTodo: boolean;
  probability: number;
  priority: "p0" | "p1" | "p2" | "p3";
  fallbackUsed: boolean;
  fallbackReason?: string;
  latencyMs: number;
  model: string;
}

export interface DecisionEngine {
  readonly modelName: string;
  scoreRelevance(query: string, candidates: RelevanceCandidate[]): Promise<RelevanceScoreResult>;
  selectCoverage(
    query: string,
    items: CoverageCandidate[],
    maxSelect: number
  ): Promise<CoverageSelectResult>;
  classifyReconciliation(
    candidateText: string,
    existing: Array<{ id: string; content: string }>
  ): Promise<ReconciliationDecision>;
  detectTodo(message: string): Promise<TodoDetectResult>;
  assessTaskFeasibility(args: {
    title: string;
    detail: string;
    category: string;
    availableCapabilities?: string[];
  }): Promise<TaskFeasibilityResult>;
}

// -------------------- Deterministic Heuristic Fallback --------------------

const TODO_RE =
  /(?:待办|提醒我|记得|跟进|截止|之前发|之前完成|明天给|周五前|下周|评审|帮忙看|todo|follow[\s-]?up|deadline|review)/i;
const URGENT_RE = /(?:紧急|立刻|马上|今天必须|线上故障|p0|asap|urgent|blocker)/i;
const HIGH_RE = /(?:重要|尽快|明天|本周|p1|high priority)/i;
const RETRACT_RE = /(?:取消|作废|不再|撤销|废除|cancel|retract|no longer)/i;
const SUPERSEDE_RE = /(?:改成|改为|调整为|更新为|换成|延期到|推迟到|changed to|moved to|updated to)/i;
const HUMAN_ONLY_RE = /(?:绩效|薪资|审批签字|线下会议|跨团队拍板|hr|salary|promotion)/i;
const NEED_INFO_RE = /(?:待补充|缺日志|没有复现|不确定需求|logid缺失|missing info)/i;

function tokenOverlap(a: string, b: string): number {
  const ta = new Set(tokenizeForFts(a).split(/\s+/).filter(Boolean));
  const tb = new Set(tokenizeForFts(b).split(/\s+/).filter(Boolean));
  if (ta.size === 0 || tb.size === 0) return 0;
  let inter = 0;
  for (const t of ta) if (tb.has(t)) inter += 1;
  return inter / Math.max(1, Math.min(ta.size, tb.size));
}

export class HeuristicDecisionEngine implements DecisionEngine {
  readonly modelName = "heuristic-fallback";

  async scoreRelevance(
    query: string,
    candidates: RelevanceCandidate[]
  ): Promise<RelevanceScoreResult> {
    const t0 = Date.now();
    const scores: RelevanceCandidateScore[] = candidates.map((c) => {
      const ov = tokenOverlap(query, `${c.text} ${c.meta ?? ""}`);
      const label: RelevanceCandidateScore["label"] =
        ov >= 0.65 ? "exact" : ov >= 0.35 ? "relevant" : ov >= 0.12 ? "weak" : "irrelevant";
      return { id: c.id, score: Number(ov.toFixed(4)), label, confidence: 0.6 };
    });
    return { scores, fallbackUsed: false, latencyMs: Date.now() - t0, model: this.modelName };
  }

  async selectCoverage(
    query: string,
    items: CoverageCandidate[],
    maxSelect: number
  ): Promise<CoverageSelectResult> {
    const t0 = Date.now();
    const scored = items
      .map((it) => ({
        id: it.id,
        prob: Math.min(0.95, Math.max(0.05, tokenOverlap(query, `${it.heading} ${it.preview}`))),
      }))
      .sort((a, b) => b.prob - a.prob);
    const probabilities: Record<string, number> = {};
    for (const s of scored) probabilities[s.id] = Number(s.prob.toFixed(4));
    const selectedIds = scored
      .filter((s) => s.prob >= 0.15)
      .slice(0, Math.max(1, maxSelect))
      .map((s) => s.id);
    return {
      selectedIds,
      probabilities,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }

  async classifyReconciliation(
    candidateText: string,
    existing: Array<{ id: string; content: string }>
  ): Promise<ReconciliationDecision> {
    const t0 = Date.now();
    if (existing.length === 0) {
      return { action: "APPEND", confidence: 0.8, fallbackUsed: false, latencyMs: 0, model: this.modelName };
    }
    let best: { id: string; ov: number } | null = null;
    for (const ex of existing) {
      const ov = tokenOverlap(candidateText, ex.content);
      if (!best || ov > best.ov) best = { id: ex.id, ov };
    }
    if (!best || best.ov < 0.2) {
      return { action: "APPEND", confidence: 0.65, fallbackUsed: false, latencyMs: Date.now() - t0, model: this.modelName };
    }
    if (best.ov >= 0.88 && !RETRACT_RE.test(candidateText) && !SUPERSEDE_RE.test(candidateText)) {
      const numsA = (candidateText.match(/\d+(?:\.\d+)?/g) ?? []).join(",");
      const numsB = (
        existing.find((e) => e.id === best!.id)?.content.match(/\d+(?:\.\d+)?/g) ?? []
      ).join(",");
      if (numsA === numsB) {
        return {
          action: "NOOP",
          targetId: best.id,
          confidence: 0.75,
          fallbackUsed: false,
          latencyMs: Date.now() - t0,
          model: this.modelName,
        };
      }
      return {
        action: "CONFLICT",
        targetId: best.id,
        confidence: 0.72,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }
    if (RETRACT_RE.test(candidateText)) {
      return { action: "RETRACT", targetId: best.id, confidence: 0.7, fallbackUsed: false, latencyMs: Date.now() - t0, model: this.modelName };
    }
    if (SUPERSEDE_RE.test(candidateText)) {
      return { action: "SUPERSEDE", targetId: best.id, confidence: 0.7, fallbackUsed: false, latencyMs: Date.now() - t0, model: this.modelName };
    }
    return {
      action: best.ov >= 0.5 ? "CONFLICT" : "APPEND",
      targetId: best.ov >= 0.5 ? best.id : undefined,
      confidence: 0.55,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }

  async detectTodo(message: string): Promise<TodoDetectResult> {
    const t0 = Date.now();
    const matched = TODO_RE.test(message);
    const priority = URGENT_RE.test(message) ? "p0" : HIGH_RE.test(message) ? "p1" : "p2";
    return {
      isTodo: matched,
      probability: matched ? 0.78 : 0.12,
      priority,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }

  async assessTaskFeasibility(args: {
    title: string;
    detail: string;
    category: string;
  }): Promise<TaskFeasibilityResult> {
    const t0 = Date.now();
    const text = `${args.title} ${args.detail}`;
    if (HUMAN_ONLY_RE.test(text)) {
      return {
        verdict: "cannot_do",
        confidence: 0.85,
        reason: "matched_human_only_heuristic",
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }
    if (NEED_INFO_RE.test(text)) {
      return {
        verdict: "need_info",
        confidence: 0.75,
        reason: "matched_need_info_heuristic",
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }
    return {
      verdict: "executable",
      confidence: 0.65,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }
}

// -------------------- OpenAI Decisions API Adapter (gpt-6-luna) --------------------

export interface OpenAIDecisionsEngineOptions {
  apiKey: string;
  model?: string;
  endpoint?: string;
  timeoutMs?: number;
  fallback?: DecisionEngine;
  fetchFn?: typeof fetch;
}

interface DecisionsApiAnswer {
  type: "predicate" | "choice" | "score";
  name: string;
  probability?: number;
  choice?: string;
  score?: number;
  confidence?: number;
  probabilities?: Array<{ value?: string | number; label?: string; probability: number }>;
}

const RELEVANCE_LEVELS = [
  { label: "irrelevant", description: "Unrelated or unhelpful for the query." },
  { label: "weak", description: "Tangentially related; does not directly answer." },
  { label: "relevant", description: "Useful supporting context or partial answer." },
  { label: "exact", description: "Directly and authoritatively answers the query." },
] as const;

export class OpenAIDecisionsEngine implements DecisionEngine {
  readonly modelName: string;
  private readonly apiKey: string;
  private readonly endpoint: string;
  private readonly timeoutMs: number;
  private readonly fallback: DecisionEngine;
  private readonly fetchFn: typeof fetch;

  constructor(opts: OpenAIDecisionsEngineOptions) {
    this.apiKey = opts.apiKey;
    this.modelName = opts.model ?? "gpt-6-luna";
    this.endpoint = opts.endpoint ?? "https://api.openai.com/v1/decisions";
    this.timeoutMs = opts.timeoutMs ?? 3000;
    this.fallback = opts.fallback ?? new HeuristicDecisionEngine();
    this.fetchFn = opts.fetchFn ?? fetch;
  }

  async scoreRelevance(
    query: string,
    candidates: RelevanceCandidate[]
  ): Promise<RelevanceScoreResult> {
    if (candidates.length === 0) {
      return { scores: [], fallbackUsed: false, latencyMs: 0, model: this.modelName };
    }
    const t0 = Date.now();
    try {
      const capped = candidates.slice(0, 16);
      const input = [
        `Query: ${query}`,
        "",
        "Candidates:",
        ...capped.map(
          (c, i) => `[C${i}] ${c.text.slice(0, 400)}${c.meta ? ` (${c.meta.slice(0, 120)})` : ""}`
        ),
      ].join("\n");

      const questions = capped.map((_c, i) => ({
        name: `rel_${i}`,
        type: "score",
        instructions: `Rate how relevant candidate [C${i}] is for answering the Query.`,
        levels: RELEVANCE_LEVELS,
      }));

      const res = await this.callApi(input, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));

      const scores: RelevanceCandidateScore[] = capped.map((c, i) => {
        const ans = byName.get(`rel_${i}`);
        if (!ans) return { id: c.id, score: 0, label: "irrelevant", confidence: 0 };
        let expected = (ans.score ?? 0) / 3;
        if (Array.isArray(ans.probabilities) && ans.probabilities.length > 0) {
          expected =
            ans.probabilities.reduce(
              (acc, p) => acc + (typeof p.value === "number" ? p.value : 0) * p.probability,
              0
            ) / 3;
        }
        const levelIdx = Math.max(0, Math.min(3, Math.round(ans.score ?? expected * 3)));
        return {
          id: c.id,
          score: Number(Math.max(0, Math.min(1, expected)).toFixed(4)),
          label: RELEVANCE_LEVELS[levelIdx]!.label,
          confidence: Number((ans.confidence ?? 0.7).toFixed(4)),
        };
      });

      return { scores, fallbackUsed: false, latencyMs: Date.now() - t0, model: res.model ?? this.modelName };
    } catch (err) {
      const fb = await this.fallback.scoreRelevance(query, candidates);
      return {
        ...fb,
        fallbackUsed: true,
        fallbackReason: err instanceof Error ? err.message : String(err),
        latencyMs: Date.now() - t0,
      };
    }
  }

  async selectCoverage(
    query: string,
    items: CoverageCandidate[],
    maxSelect: number
  ): Promise<CoverageSelectResult> {
    if (items.length === 0) {
      return { selectedIds: [], probabilities: {}, fallbackUsed: false, latencyMs: 0, model: this.modelName };
    }
    const t0 = Date.now();
    try {
      const capped = items.slice(0, 16);
      const input = [
        `Question: ${query}`,
        "",
        "Wiki Sections:",
        ...capped.map((it, i) => `[S${i}] ${it.heading}: ${it.preview.slice(0, 260)}`),
      ].join("\n");

      const questions = capped.map((_it, i) => ({
        name: `cov_${i}`,
        type: "predicate",
        instructions: `Should section [S${i}] be read to answer the Question?`,
      }));

      const res = await this.callApi(input, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));
      const probabilities: Record<string, number> = {};
      const ranked: Array<{ id: string; prob: number }> = [];

      for (let i = 0; i < capped.length; i++) {
        const it = capped[i]!;
        const prob = Number((byName.get(`cov_${i}`)?.probability ?? 0).toFixed(4));
        probabilities[it.id] = prob;
        ranked.push({ id: it.id, prob });
      }
      ranked.sort((a, b) => b.prob - a.prob);
      const selectedIds = ranked
        .filter((r) => r.prob >= 0.45)
        .slice(0, Math.max(1, maxSelect))
        .map((r) => r.id);

      return { selectedIds, probabilities, fallbackUsed: false, latencyMs: Date.now() - t0, model: res.model ?? this.modelName };
    } catch (err) {
      const fb = await this.fallback.selectCoverage(query, items, maxSelect);
      return {
        ...fb,
        fallbackUsed: true,
        fallbackReason: err instanceof Error ? err.message : String(err),
        latencyMs: Date.now() - t0,
      };
    }
  }

  async classifyReconciliation(
    candidateText: string,
    existing: Array<{ id: string; content: string }>
  ): Promise<ReconciliationDecision> {
    if (existing.length === 0) {
      return { action: "APPEND", confidence: 1, fallbackUsed: false, latencyMs: 0, model: this.modelName };
    }
    const t0 = Date.now();
    try {
      const capped = existing.slice(0, 8);
      const input = [
        `New Statement:\n${candidateText}`,
        "",
        "Existing Active Memories:",
        ...capped.map((ex, i) => `[E${i}] (id=${ex.id}) ${ex.content}`),
      ].join("\n");

      const questions = [
        {
          name: "action",
          type: "choice",
          instructions: "Classify how the New Statement relates to the Existing Active Memories.",
          choices: [
            { value: "NOOP", description: "Already covered; duplicate." },
            { value: "APPEND", description: "New independent fact." },
            { value: "SUPERSEDE", description: "Updates or replaces an older decision/schedule." },
            { value: "CONFLICT", description: "Contradicts an existing memory without clear authority." },
            { value: "RETRACT", description: "Explicitly cancels or revokes an existing memory." },
          ],
        },
        {
          name: "target_idx",
          type: "choice",
          instructions: "Which existing memory is most affected (or NONE)?",
          choices: [
            { value: "NONE", description: "No existing memory affected." },
            ...capped.map((_ex, i) => ({ value: `E${i}`, description: `Existing [E${i}]` })),
          ],
        },
      ];

      const res = await this.callApi(input, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));
      const rawAction = String(byName.get("action")?.choice ?? "APPEND");
      const action: ReconciliationAction =
        rawAction === "NOOP" ||
        rawAction === "APPEND" ||
        rawAction === "SUPERSEDE" ||
        rawAction === "CONFLICT" ||
        rawAction === "RETRACT"
          ? rawAction
          : "APPEND";

      let targetId: string | undefined;
      const rawTarget = String(byName.get("target_idx")?.choice ?? "NONE");
      if (rawTarget.startsWith("E")) {
        const idx = Number.parseInt(rawTarget.slice(1), 10);
        if (Number.isFinite(idx) && capped[idx]) targetId = capped[idx]!.id;
      }

      return {
        action,
        targetId,
        confidence: Number((byName.get("action")?.confidence ?? 0.7).toFixed(4)),
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: res.model ?? this.modelName,
      };
    } catch (err) {
      const fb = await this.fallback.classifyReconciliation(candidateText, existing);
      return {
        ...fb,
        fallbackUsed: true,
        fallbackReason: err instanceof Error ? err.message : String(err),
        latencyMs: Date.now() - t0,
      };
    }
  }

  async detectTodo(message: string): Promise<TodoDetectResult> {
    const t0 = Date.now();
    try {
      const questions = [
        {
          name: "is_todo",
          type: "predicate",
          instructions: "Does this message express an actionable work request, issue, or commitment?",
        },
        {
          name: "priority",
          type: "choice",
          instructions: "If actionable, what is the urgency priority?",
          choices: [
            { value: "p0", description: "Immediate blocker / urgent incident." },
            { value: "p1", description: "Important near-term deliverable." },
            { value: "p2", description: "Standard work item." },
            { value: "p3", description: "Low priority / nice-to-have." },
          ],
        },
      ];
      const res = await this.callApi(message, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));
      const prob = Number((byName.get("is_todo")?.probability ?? 0).toFixed(4));
      const pri = String(byName.get("priority")?.choice ?? "p2");
      return {
        isTodo: prob >= 0.5,
        probability: prob,
        priority: pri === "p0" || pri === "p1" || pri === "p2" || pri === "p3" ? pri : "p2",
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: res.model ?? this.modelName,
      };
    } catch (err) {
      const fb = await this.fallback.detectTodo(message);
      return {
        ...fb,
        fallbackUsed: true,
        fallbackReason: err instanceof Error ? err.message : String(err),
        latencyMs: Date.now() - t0,
      };
    }
  }

  async assessTaskFeasibility(args: {
    title: string;
    detail: string;
    category: string;
    availableCapabilities?: string[];
  }): Promise<TaskFeasibilityResult> {
    const t0 = Date.now();
    try {
      const input = [
        `Task Title: ${args.title}`,
        `Category: ${args.category}`,
        `Detail: ${args.detail || "(none)"}`,
        `Agent Capabilities: ${(args.availableCapabilities ?? ["code_investigation", "bugfix_mr", "doc_review_draft"]).join(", ")}`,
      ].join("\n");

      const questions = [
        {
          name: "verdict",
          type: "choice",
          instructions: "Can an autonomous agent execute this task safely with the listed capabilities?",
          choices: [
            { value: "executable", description: "Agent has clear context and can execute end-to-end safely." },
            { value: "need_info", description: "Missing key inputs (e.g. LogID, repro steps, doc link)." },
            { value: "prep_only", description: "Agent should research/draft findings first, then hand off to human." },
            { value: "cannot_do", description: "Requires human judgment, authority, or unavailable access." },
          ],
        },
      ];
      const res = await this.callApi(input, questions);
      const ans = (res.answers ?? []).find((a) => a.name === "verdict");
      const raw = String(ans?.choice ?? "prep_only");
      const verdict: TaskFeasibilityVerdict =
        raw === "executable" || raw === "need_info" || raw === "prep_only" || raw === "cannot_do"
          ? raw
          : "prep_only";

      return {
        verdict,
        confidence: Number((ans?.confidence ?? 0.7).toFixed(4)),
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: res.model ?? this.modelName,
      };
    } catch (err) {
      const fb = await this.fallback.assessTaskFeasibility(args);
      return {
        ...fb,
        fallbackUsed: true,
        fallbackReason: err instanceof Error ? err.message : String(err),
        latencyMs: Date.now() - t0,
      };
    }
  }

  private async callApi(
    input: string,
    questions: Array<Record<string, unknown>>
  ): Promise<{ id?: string; model?: string; answers?: DecisionsApiAnswer[] }> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const resp = await this.fetchFn(this.endpoint, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${this.apiKey}`,
        },
        body: JSON.stringify({ model: this.modelName, input, questions }),
        signal: controller.signal,
      });
      if (!resp.ok) {
        const bodyText = await resp.text().catch(() => "");
        throw new Error(`decisions_api_http_${resp.status}: ${bodyText.slice(0, 200)}`);
      }
      const data = (await resp.json()) as { id?: string; model?: string; answers?: DecisionsApiAnswer[] };
      if (!data || !Array.isArray(data.answers)) {
        throw new Error("decisions_api_invalid_response");
      }
      return data;
    } finally {
      clearTimeout(timer);
    }
  }
}
