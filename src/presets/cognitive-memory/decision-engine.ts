import { tokenizeForFts } from "./text-index.js";

// -------------------- Decision Engine Interfaces --------------------

export interface RelevanceCandidate {
  id: string;
  text: string;
  meta?: string;
}

export interface RelevanceCandidateScore {
  id: string;
  /** Normalized score in [0, 1]. */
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

export interface ReconciliationTarget {
  id: string;
  statement: string;
}

export interface ReconciliationDecision {
  action: ReconciliationAction;
  targetClaimId?: string;
  confidence: number;
  fallbackUsed: boolean;
  fallbackReason?: string;
  latencyMs: number;
  model: string;
}

export interface PlaybookCandidate {
  id: string;
  title: string;
  triggerConditions: string[];
  instructions: string;
}

export interface PlaybookGateResult {
  selectedIds: string[];
  probabilities: Record<string, number>;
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

/**
 * Pluggable high-precision semantic judgment interface.
 * Production implementation uses OpenAI `/v1/decisions` (`gpt-6-luna`, 0 output tokens);
 * deterministic fallback uses `HeuristicDecisionEngine`.
 */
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
    existingClaims: ReconciliationTarget[]
  ): Promise<ReconciliationDecision>;
  gatePlaybook(message: string, playbooks: PlaybookCandidate[]): Promise<PlaybookGateResult>;
  detectTodo(message: string): Promise<TodoDetectResult>;
}

// -------------------- Deterministic Heuristic Fallback Engine --------------------

const TODO_KEYWORDS_RE =
  /(?:待办|提醒我|记得|跟进|截止|之前发|之前完成|明天给|周五前|下周|todo|follow[\s-]?up|deadline|remind me|by friday|action item)/i;
const URGENT_RE = /(?:紧急|立刻|马上|今天必须|p0|asap|urgent|blocker)/i;
const HIGH_RE = /(?:重要|尽快|明天|本周|p1|high priority)/i;
const RETRACT_RE = /(?:取消|作废|不再|撤销|改口|废除|cancel|retract|no longer)/i;
const SUPERSEDE_RE = /(?:改成|改为|调整为|更新为|换成|延期到|推迟到|instead|changed to|moved to|updated to)/i;

function jaccardOverlap(a: string, b: string): number {
  const ta = new Set(tokenizeForFts(a).split(/\s+/).filter(Boolean));
  const tb = new Set(tokenizeForFts(b).split(/\s+/).filter(Boolean));
  if (ta.size === 0 || tb.size === 0) return 0;
  let inter = 0;
  for (const t of ta) {
    if (tb.has(t)) inter += 1;
  }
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
      const overlap = jaccardOverlap(query, `${c.text} ${c.meta ?? ""}`);
      const label: RelevanceCandidateScore["label"] =
        overlap >= 0.65
          ? "exact"
          : overlap >= 0.35
            ? "relevant"
            : overlap >= 0.12
              ? "weak"
              : "irrelevant";
      return {
        id: c.id,
        score: Number(overlap.toFixed(4)),
        label,
        confidence: 0.6,
      };
    });
    return {
      scores,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }

  async selectCoverage(
    query: string,
    items: CoverageCandidate[],
    maxSelect: number
  ): Promise<CoverageSelectResult> {
    const t0 = Date.now();
    const scored = items.map((it) => ({
      id: it.id,
      prob: Math.min(0.95, Math.max(0.05, jaccardOverlap(query, `${it.heading} ${it.preview}`))),
    }));
    scored.sort((a, b) => b.prob - a.prob);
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
    existingClaims: ReconciliationTarget[]
  ): Promise<ReconciliationDecision> {
    const t0 = Date.now();
    if (existingClaims.length === 0) {
      return {
        action: "APPEND",
        confidence: 0.8,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }

    let best: { id: string; overlap: number } | null = null;
    for (const ex of existingClaims) {
      const ov = jaccardOverlap(candidateText, ex.statement);
      if (!best || ov > best.overlap) {
        best = { id: ex.id, overlap: ov };
      }
    }

    if (!best || best.overlap < 0.2) {
      return {
        action: "APPEND",
        confidence: 0.65,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }
    if (best.overlap >= 0.88 && !RETRACT_RE.test(candidateText) && !SUPERSEDE_RE.test(candidateText)) {
      return {
        action: "NOOP",
        targetClaimId: best.id,
        confidence: 0.75,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }
    if (RETRACT_RE.test(candidateText)) {
      return {
        action: "RETRACT",
        targetClaimId: best.id,
        confidence: 0.7,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }
    if (SUPERSEDE_RE.test(candidateText)) {
      return {
        action: "SUPERSEDE",
        targetClaimId: best.id,
        confidence: 0.7,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: this.modelName,
      };
    }
    return {
      action: best.overlap >= 0.5 ? "CONFLICT" : "APPEND",
      targetClaimId: best.overlap >= 0.5 ? best.id : undefined,
      confidence: 0.55,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }

  async gatePlaybook(message: string, playbooks: PlaybookCandidate[]): Promise<PlaybookGateResult> {
    const t0 = Date.now();
    const probabilities: Record<string, number> = {};
    const selectedIds: string[] = [];
    for (const pb of playbooks) {
      const condText = `${pb.title} ${pb.triggerConditions.join(" ")} ${pb.instructions}`;
      const prob = jaccardOverlap(message, condText);
      probabilities[pb.id] = Number(prob.toFixed(4));
      if (prob >= 0.12 || pb.triggerConditions.length === 0) {
        selectedIds.push(pb.id);
      }
    }
    return {
      selectedIds,
      probabilities,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }

  async detectTodo(message: string): Promise<TodoDetectResult> {
    const t0 = Date.now();
    const matched = TODO_KEYWORDS_RE.test(message);
    const priority: TodoDetectResult["priority"] = URGENT_RE.test(message)
      ? "p0"
      : HIGH_RE.test(message)
        ? "p1"
        : "p2";
    return {
      isTodo: matched,
      probability: matched ? 0.78 : 0.12,
      priority,
      fallbackUsed: false,
      latencyMs: Date.now() - t0,
      model: this.modelName,
    };
  }
}

// -------------------- OpenAI Decisions API Adapter (gpt-6-luna) --------------------

export interface OpenAIDecisionsEngineOptions {
  apiKey: string;
  /** Defaults to `"gpt-6-luna"` (verified live on OpenAI `/v1/decisions`). */
  model?: string;
  /** Defaults to `"https://api.openai.com/v1/decisions"`. */
  endpoint?: string;
  /** Hard per-request timeout in milliseconds (defaults to `3000`). */
  timeoutMs?: number;
  /** Fallback engine invoked automatically on timeout / 429 / network / schema error. */
  fallback?: DecisionEngine;
  /** Optional custom fetch implementation for unit testing. */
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

interface DecisionsApiResponse {
  id?: string;
  model?: string;
  answers?: DecisionsApiAnswer[];
}

const RELEVANCE_LEVELS = [
  { label: "irrelevant", description: "Completely unrelated or unhelpful for the query." },
  { label: "weak", description: "Only tangentially related; does not directly answer the query." },
  { label: "relevant", description: "Useful supporting context or partial answer to the query." },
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
      const inputLines = [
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

      const res = await this.callDecisionsApi(inputLines, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));

      const scores: RelevanceCandidateScore[] = capped.map((c, i) => {
        const ans = byName.get(`rel_${i}`);
        if (!ans) {
          return { id: c.id, score: 0, label: "irrelevant", confidence: 0 };
        }
        // Compute smooth probability-weighted expected score in [0, 1]
        let expected = (ans.score ?? 0) / 3;
        if (Array.isArray(ans.probabilities) && ans.probabilities.length > 0) {
          let sum = 0;
          for (const p of ans.probabilities) {
            const val = typeof p.value === "number" ? p.value : 0;
            sum += val * p.probability;
          }
          expected = sum / 3;
        }
        const levelIdx = Math.max(0, Math.min(3, Math.round(ans.score ?? expected * 3)));
        const label = RELEVANCE_LEVELS[levelIdx]!.label;
        return {
          id: c.id,
          score: Number(Math.max(0, Math.min(1, expected)).toFixed(4)),
          label,
          confidence: Number((ans.confidence ?? 0.7).toFixed(4)),
        };
      });

      return {
        scores,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: res.model ?? this.modelName,
      };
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
      return {
        selectedIds: [],
        probabilities: {},
        fallbackUsed: false,
        latencyMs: 0,
        model: this.modelName,
      };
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
        instructions: `Should section [S${i}] be opened to accurately answer the Question?`,
      }));

      const res = await this.callDecisionsApi(input, questions);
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

      return {
        selectedIds,
        probabilities,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: res.model ?? this.modelName,
      };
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
    existingClaims: ReconciliationTarget[]
  ): Promise<ReconciliationDecision> {
    if (existingClaims.length === 0) {
      return {
        action: "APPEND",
        confidence: 1,
        fallbackUsed: false,
        latencyMs: 0,
        model: this.modelName,
      };
    }
    const t0 = Date.now();
    try {
      const capped = existingClaims.slice(0, 8);
      const input = [
        `New Candidate Statement:\n${candidateText}`,
        "",
        "Existing Active Claims:",
        ...capped.map((ex, i) => `[E${i}] (id=${ex.id}) ${ex.statement}`),
      ].join("\n");

      const questions: Array<Record<string, unknown>> = [
        {
          name: "action",
          type: "choice",
          instructions:
            "Classify how the New Candidate Statement relates to the Existing Active Claims.",
          choices: [
            { value: "NOOP", description: "Already fully covered by an existing claim; duplicate." },
            { value: "APPEND", description: "New independent fact that does not replace existing claims." },
            {
              value: "SUPERSEDE",
              description: "Clearly updates or replaces an older existing decision/schedule/status.",
            },
            {
              value: "CONFLICT",
              description: "Directly contradicts an existing claim without clear authority to replace.",
            },
            {
              value: "RETRACT",
              description: "Explicitly cancels, revokes, or negates an existing claim.",
            },
          ],
        },
        {
          name: "target_idx",
          type: "choice",
          instructions: "Which existing claim is most affected (or NONE if APPEND)?",
          choices: [
            { value: "NONE", description: "No existing claim is replaced or contradicted." },
            ...capped.map((_ex, i) => ({
              value: `E${i}`,
              description: `Existing claim [E${i}]`,
            })),
          ],
        },
      ];

      const res = await this.callDecisionsApi(input, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));
      const actionAns = byName.get("action");
      const targetAns = byName.get("target_idx");

      const rawAction = String(actionAns?.choice ?? "APPEND");
      const action: ReconciliationAction =
        rawAction === "NOOP" ||
        rawAction === "APPEND" ||
        rawAction === "SUPERSEDE" ||
        rawAction === "CONFLICT" ||
        rawAction === "RETRACT"
          ? rawAction
          : "APPEND";

      let targetClaimId: string | undefined;
      const rawTarget = String(targetAns?.choice ?? "NONE");
      if (rawTarget.startsWith("E")) {
        const idx = Number.parseInt(rawTarget.slice(1), 10);
        if (Number.isFinite(idx) && capped[idx]) {
          targetClaimId = capped[idx]!.id;
        }
      }

      return {
        action,
        targetClaimId,
        confidence: Number((actionAns?.confidence ?? 0.7).toFixed(4)),
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: res.model ?? this.modelName,
      };
    } catch (err) {
      const fb = await this.fallback.classifyReconciliation(candidateText, existingClaims);
      return {
        ...fb,
        fallbackUsed: true,
        fallbackReason: err instanceof Error ? err.message : String(err),
        latencyMs: Date.now() - t0,
      };
    }
  }

  async gatePlaybook(message: string, playbooks: PlaybookCandidate[]): Promise<PlaybookGateResult> {
    if (playbooks.length === 0) {
      return {
        selectedIds: [],
        probabilities: {},
        fallbackUsed: false,
        latencyMs: 0,
        model: this.modelName,
      };
    }
    const t0 = Date.now();
    try {
      const capped = playbooks.slice(0, 12);
      const input = [
        `Incoming Message / Situation:\n${message}`,
        "",
        "Candidate Playbooks:",
        ...capped.map(
          (pb, i) =>
            `[P${i}] ${pb.title} | triggers: ${pb.triggerConditions.join(", ") || "always"} | rule: ${pb.instructions.slice(0, 200)}`
        ),
      ].join("\n");

      const questions = capped.map((_pb, i) => ({
        name: `pb_${i}`,
        type: "predicate",
        instructions: `Does playbook [P${i}] apply to the Incoming Message / Situation?`,
      }));

      const res = await this.callDecisionsApi(input, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));
      const probabilities: Record<string, number> = {};
      const selectedIds: string[] = [];

      for (let i = 0; i < capped.length; i++) {
        const pb = capped[i]!;
        const prob = Number((byName.get(`pb_${i}`)?.probability ?? 0).toFixed(4));
        probabilities[pb.id] = prob;
        if (prob >= 0.5) {
          selectedIds.push(pb.id);
        }
      }

      return {
        selectedIds,
        probabilities,
        fallbackUsed: false,
        latencyMs: Date.now() - t0,
        model: res.model ?? this.modelName,
      };
    } catch (err) {
      const fb = await this.fallback.gatePlaybook(message, playbooks);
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
          instructions:
            "Does this message contain an actionable commitment, task, follow-up, or explicit reminder for someone?",
        },
        {
          name: "priority",
          type: "choice",
          instructions: "If this is a task/commitment, what is its urgency priority?",
          choices: [
            { value: "p0", description: "Immediate blocker or urgent today." },
            { value: "p1", description: "Important near-term deliverable (tomorrow / this week)." },
            { value: "p2", description: "Standard routine follow-up." },
            { value: "p3", description: "Low priority / nice-to-have." },
          ],
        },
      ];

      const res = await this.callDecisionsApi(message, questions);
      const byName = new Map((res.answers ?? []).map((a) => [a.name, a]));
      const prob = Number((byName.get("is_todo")?.probability ?? 0).toFixed(4));
      const rawPri = String(byName.get("priority")?.choice ?? "p2");
      const priority: TodoDetectResult["priority"] =
        rawPri === "p0" || rawPri === "p1" || rawPri === "p2" || rawPri === "p3" ? rawPri : "p2";

      return {
        isTodo: prob >= 0.5,
        probability: prob,
        priority,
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

  private async callDecisionsApi(
    input: string,
    questions: Array<Record<string, unknown>>
  ): Promise<DecisionsApiResponse> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const resp = await this.fetchFn(this.endpoint, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${this.apiKey}`,
        },
        body: JSON.stringify({
          model: this.modelName,
          input,
          questions,
        }),
        signal: controller.signal,
      });

      if (!resp.ok) {
        const bodyText = await resp.text().catch(() => "");
        throw new Error(`decisions_api_http_${resp.status}: ${bodyText.slice(0, 200)}`);
      }
      const data = (await resp.json()) as DecisionsApiResponse;
      if (!data || !Array.isArray(data.answers)) {
        throw new Error("decisions_api_invalid_response");
      }
      return data;
    } finally {
      clearTimeout(timer);
    }
  }
}

// -------------------- Pluggable Embedding Provider --------------------

export interface EmbeddingProvider {
  readonly modelName: string;
  embed(texts: string[]): Promise<number[][]>;
}

export interface OpenAIEmbeddingProviderOptions {
  apiKey: string;
  model?: string;
  endpoint?: string;
  timeoutMs?: number;
  fetchFn?: typeof fetch;
}

export class OpenAIEmbeddingProvider implements EmbeddingProvider {
  readonly modelName: string;
  private readonly apiKey: string;
  private readonly endpoint: string;
  private readonly timeoutMs: number;
  private readonly fetchFn: typeof fetch;

  constructor(opts: OpenAIEmbeddingProviderOptions) {
    this.apiKey = opts.apiKey;
    this.modelName = opts.model ?? "text-embedding-3-small";
    this.endpoint = opts.endpoint ?? "https://api.openai.com/v1/embeddings";
    this.timeoutMs = opts.timeoutMs ?? 5000;
    this.fetchFn = opts.fetchFn ?? fetch;
  }

  async embed(texts: string[]): Promise<number[][]> {
    if (texts.length === 0) return [];
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const resp = await this.fetchFn(this.endpoint, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${this.apiKey}`,
        },
        body: JSON.stringify({
          model: this.modelName,
          input: texts,
        }),
        signal: controller.signal,
      });

      if (!resp.ok) {
        const errText = await resp.text().catch(() => "");
        throw new Error(`embeddings_api_http_${resp.status}: ${errText.slice(0, 200)}`);
      }
      const json = (await resp.json()) as {
        data?: Array<{ index: number; embedding: number[] }>;
      };
      if (!json || !Array.isArray(json.data)) {
        throw new Error("embeddings_api_invalid_response");
      }
      const ordered = [...json.data].sort((a, b) => a.index - b.index);
      return ordered.map((d) => d.embedding);
    } finally {
      clearTimeout(timer);
    }
  }
}
