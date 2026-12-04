import type { AuditStore } from "../../kernel/audit-store.js";
import type {
  ContextContribution,
  ContextProvider,
  ContextProviderRequest,
  RetrievalCandidateTrace,
  RetrievalFunnelRecord,
} from "../../kernel/types.js";
import {
  HeuristicDecisionEngine,
  type DecisionEngine,
  type EmbeddingProvider,
} from "./decision-engine.js";
import type { CognitiveStore } from "./store.js";
import { estimateTokens } from "./text-index.js";
import type {
  AccessScope,
  ClaimRecord,
  CommitmentRecord,
  EntityRecord,
  EvidenceRecord,
  PlaybookRecord,
  VerificationLevel,
  WikiSectionRecord,
} from "./types.js";

export interface CognitiveRetrievalEngineOptions {
  store: CognitiveStore;
  decisionEngine?: DecisionEngine;
  embeddingProvider?: EmbeddingProvider;
  auditStore?: AuditStore;
  /** Default token budget for Hot Context injection (defaults to 1200). */
  defaultMaxHotTokens?: number;
  /** Minimum decision score [0..1] to pass fail-closed cutoff (defaults to 0.25). */
  minDecisionScore?: number;
  /** Number of top RRF candidates passed into DecisionEngine (defaults to 10). */
  rerankTopK?: number;
}

export interface HotContextRequest {
  scope: AccessScope;
  traceId?: string;
  sessionKey?: string;
  chatId?: string;
  senderExternalId?: string;
  senderName?: string;
  messageText?: string;
  maxTokens?: number;
  /** If true, increments playbook hit counters for selected playbooks. */
  recordHits?: boolean;
  /** Internal: skip direct auditStore write when caller (e.g. SessionRuntime) persists the funnel. */
  skipAuditRecord?: boolean;
}

export interface HotContextResult {
  text: string;
  tokenEstimate: number;
  linkedEntities: EntityRecord[];
  commitments: CommitmentRecord[];
  playbooks: PlaybookRecord[];
  wikiRadarSlugs: string[];
  funnel: Omit<RetrievalFunnelRecord, "id">;
}

export interface RecallRequest {
  query: string;
  scope: AccessScope;
  traceId?: string;
  sessionKey?: string;
  limit?: number;
  /** Optional point-in-time query (bi-temporal time-travel). */
  atTimeMs?: number;
  includeHistorical?: boolean;
  /** Set true to skip DecisionEngine reranking and return pure RRF × Cognitive scores. */
  skipDecisionRerank?: boolean;
  /** Set true when called from dry-run simulator (marks audit mode = "simulate"). */
  simulate?: boolean;
  /** Optional: skip writing retrieval funnel to AuditStore. */
  skipAuditRecord?: boolean;
}

export interface RecalledClaimItem {
  claim: ClaimRecord;
  evidence: EvidenceRecord[];
  rrfScore: number;
  cogScore: number;
  decisionScore?: number;
  decisionLabel?: string;
  finalScore: number;
  contestedWarning: boolean;
  channels: {
    ftsRank?: number;
    graphRank?: number;
    vecRank?: number;
  };
}

export interface RecallResult {
  items: RecalledClaimItem[];
  linkedEntities: EntityRecord[];
  hasContested: boolean;
  fallbackUsed: boolean;
  funnel: Omit<RetrievalFunnelRecord, "id">;
}

export interface WikiSectionSelectRequest {
  query: string;
  scope: AccessScope;
  pageSlug?: string;
  maxSections?: number;
  traceId?: string;
  sessionKey?: string;
  /** Optional: skip writing retrieval funnel to AuditStore. */
  skipAuditRecord?: boolean;
}

export interface WikiSectionSelectResult {
  sections: WikiSectionRecord[];
  probabilities: Record<string, number>;
  fallbackUsed: boolean;
  funnel: Omit<RetrievalFunnelRecord, "id">;
}

const VERIFICATION_MULTIPLIER: Record<VerificationLevel, number> = {
  owner_verified: 1.35,
  system_verified: 1.2,
  corroborated: 1.1,
  inferred: 0.95,
  unverified: 0.8,
};

const RRF_K = 60;
const W_GRAPH = 1.2;
const W_FTS = 1.0;
const W_VEC = 0.9;

/**
 * Dual-Mode Cognitive Retrieval Engine:
 * - Mode A (`compileHotContext`): deterministic, strictly token-budgeted background briefing
 * - Mode B (`recall`): 3-channel (FTS5 + 2-Hop Graph + Vector) RRF × 4 Cognitive Multipliers + Decisions API
 * - Mode C (`selectWikiSections`): L1 -> L2 coverage selection via Decisions API
 */
export class CognitiveRetrievalEngine {
  readonly store: CognitiveStore;
  readonly decisionEngine: DecisionEngine;
  readonly embeddingProvider?: EmbeddingProvider;
  private readonly auditStore?: AuditStore;
  private readonly defaultMaxHotTokens: number;
  private readonly minDecisionScore: number;
  private readonly rerankTopK: number;

  constructor(opts: CognitiveRetrievalEngineOptions) {
    this.store = opts.store;
    this.decisionEngine = opts.decisionEngine ?? new HeuristicDecisionEngine();
    this.embeddingProvider = opts.embeddingProvider;
    this.auditStore = opts.auditStore;
    this.defaultMaxHotTokens = opts.defaultMaxHotTokens ?? 1200;
    this.minDecisionScore = opts.minDecisionScore ?? 0.25;
    this.rerankTopK = opts.rerankTopK ?? 10;
  }

  // -------------------- Mode A: Hot Context Compiler --------------------

  async compileHotContext(req: HotContextRequest): Promise<HotContextResult> {
    const t0 = Date.now();
    const maxTokens = req.maxTokens ?? this.defaultMaxHotTokens;
    const linkedEntities: EntityRecord[] = [];
    const seenEntityIds = new Set<string>();

    const addEntity = (e: EntityRecord | null) => {
      if (e && !seenEntityIds.has(e.id)) {
        seenEntityIds.add(e.id);
        linkedEntities.push(e);
      }
    };

    if (req.senderExternalId) {
      addEntity(this.store.getEntityByExternalId(req.senderExternalId, req.scope));
    }
    if (req.senderName) {
      addEntity(this.store.resolveEntity(req.senderName, req.scope));
    }
    if (req.chatId) {
      addEntity(this.store.getEntityByExternalId(req.chatId, req.scope));
    }
    if (req.messageText) {
      for (const e of this.store.findEntitiesInText(req.messageText, req.scope, 6)) {
        addEntity(e);
      }
    }

    // Expand 1-hop project neighbors from seed entities
    if (linkedEntities.length > 0) {
      const neighbors = this.store.getGraphNeighbors(
        linkedEntities.map((e) => e.id),
        req.scope,
        1
      );
      for (const n of neighbors.slice(0, 6)) {
        const ent = this.store.getEntity(n.entityId, req.scope);
        if (ent && (ent.kind === "project" || ent.kind === "system" || ent.kind === "person")) {
          addEntity(ent);
        }
      }
    }

    // Active commitments scoped to chat / project / owner
    const commitmentsMap = new Map<string, CommitmentRecord>();
    const addCommitments = (rows: CommitmentRecord[]) => {
      for (const c of rows) commitmentsMap.set(c.id, c);
    };
    if (req.chatId) {
      addCommitments(
        this.store.listCommitments(
          { status: ["open", "blocked"], chatId: req.chatId, limit: 8 },
          req.scope
        )
      );
    }
    for (const ent of linkedEntities) {
      if (ent.kind === "project") {
        addCommitments(
          this.store.listCommitments(
            { status: ["open", "blocked"], projectEntityId: ent.id, limit: 6 },
            req.scope
          )
        );
      }
    }
    if (commitmentsMap.size === 0 && req.scope.isOwnerPrivateContext) {
      addCommitments(
        this.store.listCommitments({ status: ["open", "blocked"], limit: 6 }, req.scope)
      );
    }
    const commitments = [...commitmentsMap.values()].slice(0, 8);

    // Active playbooks (gated by DecisionEngine when >2 playbooks and messageText exists)
    const candidatePlaybooks = this.store.listPlaybooks(
      { status: "active", scopeKey: req.chatId ? `chat:${req.chatId}` : undefined, limit: 12 },
      req.scope
    );

    let selectedPlaybooks = candidatePlaybooks;
    let fallbackUsed = false;
    const candidateTraces: RetrievalCandidateTrace[] = [];

    if (candidatePlaybooks.length > 2 && req.messageText && req.messageText.trim()) {
      const gate = await this.decisionEngine.gatePlaybook(
        req.messageText,
        candidatePlaybooks.map((pb) => ({
          id: pb.id,
          title: pb.title,
          triggerConditions: pb.triggerConditions,
          instructions: pb.instructions,
        }))
      );
      fallbackUsed = gate.fallbackUsed;
      const selectedSet = new Set(gate.selectedIds);
      selectedPlaybooks = candidatePlaybooks.filter((pb) => selectedSet.has(pb.id));
      for (const pb of candidatePlaybooks) {
        const prob = gate.probabilities[pb.id] ?? 0;
        const selected = selectedSet.has(pb.id);
        candidateTraces.push({
          id: pb.id,
          kind: "playbook",
          title: pb.title,
          scope: pb.ring,
          decisionScore: prob,
          selected,
          dropReason: selected ? undefined : "playbook_gate_below_threshold",
        });
      }
    } else {
      selectedPlaybooks = candidatePlaybooks.slice(0, 4);
      for (const pb of candidatePlaybooks) {
        const selected = selectedPlaybooks.some((s) => s.id === pb.id);
        candidateTraces.push({
          id: pb.id,
          kind: "playbook",
          title: pb.title,
          scope: pb.ring,
          selected,
          dropReason: selected ? undefined : "hot_context_cap",
        });
      }
    }

    if (req.recordHits) {
      for (const pb of selectedPlaybooks) {
        this.store.recordPlaybookHit(pb.id);
      }
    }

    // L0 Wiki radar (titles + compact summaries)
    const wikiPages = this.store.listWikiPages(req.scope, 6);
    const wikiRadarSlugs = wikiPages.map((p) => p.slug);

    // Assemble strictly token-budgeted Hot Context text
    const sections: string[] = [];
    let usedTokens = 0;
    const tryAppend = (block: string) => {
      const cost = estimateTokens(block);
      if (usedTokens + cost <= maxTokens) {
        sections.push(block);
        usedTokens += cost;
      }
    };

    if (selectedPlaybooks.length > 0) {
      const lines = [
        "### Active Behavioral Playbooks",
        ...selectedPlaybooks.map((pb) => `- **${pb.title}**: ${pb.instructions}`),
      ];
      tryAppend(lines.join("\n"));
    }

    if (commitments.length > 0) {
      const lines = [
        "### Open Commitments / Todos",
        ...commitments.map((c) => {
          const due = c.dueAtMs ? ` (due: ${new Date(c.dueAtMs).toISOString().slice(0, 10)})` : "";
          return `- [${c.priority.toUpperCase()}/${c.status}] ${c.title}${due}`;
        }),
      ];
      tryAppend(lines.join("\n"));
    }

    if (linkedEntities.length > 0) {
      const lines = [
        "### Relevant Entities",
        ...linkedEntities
          .slice(0, 6)
          .map((e) => `- ${e.canonicalName} (${e.kind})${e.summary ? `: ${e.summary}` : ""}`),
      ];
      tryAppend(lines.join("\n"));
    }

    if (wikiPages.length > 0) {
      const lines = [
        "### Available Knowledge Pages (L0 Radar — open via recall/wiki tools if needed)",
        ...wikiPages.map(
          (p) => `- \`${p.slug}\` (${p.title})${p.summary ? `: ${p.summary.slice(0, 100)}` : ""}`
        ),
      ];
      tryAppend(lines.join("\n"));
    }

    const text = sections.join("\n\n");
    for (const c of commitments) {
      candidateTraces.push({
        id: c.id,
        kind: "commitment",
        title: c.title,
        scope: c.ring,
        selected: true,
      });
    }

    const funnel: Omit<RetrievalFunnelRecord, "id"> = {
      traceId: req.traceId,
      sessionKey: req.sessionKey,
      tsMs: Date.now(),
      mode: "hot_context",
      query: req.messageText ?? "",
      allowedScopes: req.scope.allowedRings,
      candidateCount: candidateTraces.length,
      selectedIds: candidateTraces.filter((c) => c.selected).map((c) => c.id),
      droppedIds: candidateTraces
        .filter((c) => !c.selected)
        .map((c) => ({ id: c.id, reason: c.dropReason ?? "dropped" })),
      candidates: candidateTraces,
      durationMs: Date.now() - t0,
      fallbackUsed,
      provider: "cognitive-memory",
      metadata: {
        tokenEstimate: usedTokens,
        maxTokens,
        linkedEntityCount: linkedEntities.length,
        wikiRadarCount: wikiRadarSlugs.length,
      },
    };

    if (!req.skipAuditRecord) {
      this.auditStore?.recordRetrieval(funnel);
    }

    return {
      text,
      tokenEstimate: usedTokens,
      linkedEntities,
      commitments,
      playbooks: selectedPlaybooks,
      wikiRadarSlugs,
      funnel,
    };
  }

  // -------------------- Mode B: Active Recall (3-Channel RRF + Cognitive Multipliers + Decisions API) --------------------

  async recall(req: RecallRequest): Promise<RecallResult> {
    const t0 = Date.now();
    const limit = Math.max(1, Math.min(30, req.limit ?? 8));

    // Fail-closed immediately if no allowedRings
    if (!req.scope || req.scope.allowedRings.length === 0) {
      const emptyFunnel: Omit<RetrievalFunnelRecord, "id"> = {
        traceId: req.traceId,
        sessionKey: req.sessionKey,
        tsMs: Date.now(),
        mode: req.simulate ? "simulate" : "active_recall",
        query: req.query,
        allowedScopes: [],
        candidateCount: 0,
        selectedIds: [],
        droppedIds: [],
        candidates: [],
        durationMs: Date.now() - t0,
        fallbackUsed: false,
        provider: "cognitive-memory",
        metadata: { failClosedReason: "empty_allowed_rings" },
      };
      this.auditStore?.recordRetrieval(emptyFunnel);
      return {
        items: [],
        linkedEntities: [],
        hasContested: false,
        fallbackUsed: false,
        funnel: emptyFunnel,
      };
    }

    // 1. Entity Alias Linking
    const linkedEntities = this.store.findEntitiesInText(req.query, req.scope, 10);
    const seedEntityIds = linkedEntities.map((e) => e.id);

    // 2. Channel 1 (FTS5 BM25) + Channel 2 (2-Hop Graph) + Channel 3 (Vector Cosine)
    const ftsHits = this.store.searchClaimsFts(req.query, req.scope, {
      limit: 30,
      includeHistorical: req.includeHistorical,
      atTimeMs: req.atTimeMs,
    });

    const graphNeighbors = this.store.getGraphNeighbors(
      seedEntityIds,
      req.scope,
      2,
      req.atTimeMs ?? Date.now()
    );
    const graphEntityIds = [
      ...seedEntityIds,
      ...graphNeighbors.map((n) => n.entityId),
    ];
    const graphClaims = this.store.searchClaimsByEntities(graphEntityIds, req.scope, {
      limit: 30,
      includeHistorical: req.includeHistorical,
      atTimeMs: req.atTimeMs,
    });

    let vecHits: Array<{ targetId: string; score: number }> = [];
    if (this.embeddingProvider) {
      try {
        const [qVec] = await this.embeddingProvider.embed([req.query]);
        if (qVec && qVec.length > 0) {
          vecHits = this.store.searchEmbeddingsCosine("claim", qVec, req.scope, {
            model: this.embeddingProvider.modelName,
            limit: 30,
            minScore: 0.2,
          });
        }
      } catch {
        // Vector channel degrades gracefully to FTS + Graph
      }
    }

    // 3. Merge candidates across the 3 channels & compute Weighted RRF
    interface MergedCandidate {
      claim: ClaimRecord;
      ftsRank?: number;
      graphRank?: number;
      vecRank?: number;
      rrfScore: number;
      cogScore: number;
    }

    const byId = new Map<string, MergedCandidate>();
    const ensure = (claim: ClaimRecord): MergedCandidate => {
      let entry = byId.get(claim.id);
      if (!entry) {
        entry = { claim, rrfScore: 0, cogScore: 0 };
        byId.set(claim.id, entry);
      }
      return entry;
    };

    for (const h of ftsHits) {
      const e = ensure(h.claim);
      e.ftsRank = h.fts.rank;
      e.rrfScore += W_FTS / (RRF_K + h.fts.rank);
    }

    const seedSet = new Set(seedEntityIds);
    graphClaims.forEach((claim, idx) => {
      const rank = idx + 1;
      const e = ensure(claim);
      e.graphRank = rank;
      // Direct seed entity hit gets full graph weight; 2-hop neighbor gets slight discount
      const isDirect =
        (claim.subjectEntityId && seedSet.has(claim.subjectEntityId)) ||
        (claim.objectEntityId && seedSet.has(claim.objectEntityId));
      e.rrfScore += (isDirect ? W_GRAPH : W_GRAPH * 0.8) / (RRF_K + rank);
    });

    for (let i = 0; i < vecHits.length; i++) {
      const hit = vecHits[i]!;
      const claim = this.store.getClaim(hit.targetId, req.scope);
      if (!claim) continue;
      if (!req.includeHistorical && claim.status !== "active" && claim.status !== "contested") {
        continue;
      }
      const rank = i + 1;
      const e = ensure(claim);
      e.vecRank = rank;
      e.rrfScore += W_VEC / (RRF_K + rank);
    }

    // 4. Apply 4 Cognitive Multipliers (M_verify × M_time × M_scope × M_salience)
    const nowMs = req.atTimeMs ?? Date.now();
    for (const entry of byId.values()) {
      const c = entry.claim;
      const mVerify = VERIFICATION_MULTIPLIER[c.verification] ?? 1.0;

      // Time decay exempt for preferences, procedures, and owner_verified rules
      const exemptDecay =
        c.category === "preference" ||
        c.category === "procedure" ||
        c.verification === "owner_verified";
      const ageDays = Math.max(0, (nowMs - c.updatedAtMs) / (24 * 3600_000));
      const mTime = exemptDecay ? 1.0 : 0.65 + 0.35 * Math.exp(-ageDays / 60);

      const mScope =
        req.scope.chatId && c.ring === `chat_local:${req.scope.chatId}`
          ? 1.15
          : (c.subjectEntityId && seedSet.has(c.subjectEntityId)) ||
              (c.objectEntityId && seedSet.has(c.objectEntityId))
            ? 1.08
            : 1.0;

      const mSalience = 0.8 + 0.4 * c.salience;
      const statusPenalty = c.status === "superseded" ? 0.55 : 1.0;

      entry.cogScore = entry.rrfScore * mVerify * mTime * mScope * mSalience * statusPenalty;
    }

    const ranked = [...byId.values()].sort((a, b) => b.cogScore - a.cogScore);

    // 5. Optional DecisionEngine semantic refinement + Fail-Closed floor
    let fallbackUsed = false;
    const decisionById = new Map<string, { score: number; label: string }>();

    if (!req.skipDecisionRerank && ranked.length > 0) {
      const topForDecision = ranked.slice(0, this.rerankTopK);
      const linkedNames = linkedEntities.map((e) => e.canonicalName).join(", ");
      const decRes = await this.decisionEngine.scoreRelevance(
        req.query,
        topForDecision.map((m) => {
          const subj = m.claim.subjectEntityId
            ? this.store.getEntity(m.claim.subjectEntityId, req.scope)?.canonicalName
            : undefined;
          const graphHint = m.graphRank && linkedNames ? ` linked_from=${linkedNames}` : "";
          const subjHint = subj ? ` subject=${subj}` : "";
          return {
            id: m.claim.id,
            text: m.claim.statement,
            meta: `${m.claim.category}/${m.claim.verification}/${m.claim.status}${subjHint}${graphHint}`,
          };
        })
      );
      fallbackUsed = decRes.fallbackUsed;
      for (const s of decRes.scores) {
        decisionById.set(s.id, { score: s.score, label: s.label });
      }
    }

    const scoredAll = ranked.map((m) => {
      const dec = decisionById.get(m.claim.id);
      // Normalize cogScore gently into [0..1] scale for blending with decisionScore
      const normCog = Math.min(1, m.cogScore * 20);
      const finalScore =
        dec !== undefined ? 0.65 * dec.score + 0.35 * normCog : normCog;
      return { ...m, dec, finalScore };
    });

    scoredAll.sort((a, b) => b.finalScore - a.finalScore);

    const selectedItems: RecalledClaimItem[] = [];
    const candidateTraces: RetrievalCandidateTrace[] = [];

    for (const item of scoredAll) {
      let dropReason: string | undefined;
      const isHeuristic =
        fallbackUsed || this.decisionEngine.modelName === "heuristic-fallback";
      const multiChannelGraphBoost =
        isHeuristic && item.graphRank !== undefined && item.ftsRank !== undefined;

      if (
        !multiChannelGraphBoost &&
        item.dec &&
        (item.dec.label === "irrelevant" || item.dec.score < this.minDecisionScore)
      ) {
        dropReason = `below_relevance_floor(${item.dec.label}:${item.dec.score})`;
      } else if (selectedItems.length >= limit) {
        dropReason = "top_k_cap";
      }

      const selected = !dropReason;
      if (selected) {
        const evidence = this.store.getEvidenceByIds(item.claim.evidenceIds, req.scope);
        selectedItems.push({
          claim: item.claim,
          evidence,
          rrfScore: Number(item.rrfScore.toFixed(6)),
          cogScore: Number(item.cogScore.toFixed(6)),
          decisionScore: item.dec?.score,
          decisionLabel: item.dec?.label,
          finalScore: Number(item.finalScore.toFixed(4)),
          contestedWarning: item.claim.status === "contested",
          channels: {
            ftsRank: item.ftsRank,
            graphRank: item.graphRank,
            vecRank: item.vecRank,
          },
        });
      }

      candidateTraces.push({
        id: item.claim.id,
        kind: "claim",
        title: item.claim.statement.slice(0, 120),
        scope: item.claim.ring,
        ftsRank: item.ftsRank,
        graphRank: item.graphRank,
        vecRank: item.vecRank,
        rrfScore: Number(item.rrfScore.toFixed(6)),
        cogScore: Number(item.cogScore.toFixed(6)),
        decisionScore: item.dec?.score,
        decisionLabel: item.dec?.label,
        selected,
        dropReason,
      });
    }

    const funnel: Omit<RetrievalFunnelRecord, "id"> = {
      traceId: req.traceId,
      sessionKey: req.sessionKey,
      tsMs: Date.now(),
      mode: req.simulate ? "simulate" : "active_recall",
      query: req.query,
      allowedScopes: req.scope.allowedRings,
      candidateCount: candidateTraces.length,
      selectedIds: selectedItems.map((i) => i.claim.id),
      droppedIds: candidateTraces
        .filter((c) => !c.selected)
        .map((c) => ({ id: c.id, reason: c.dropReason ?? "dropped" })),
      candidates: candidateTraces,
      durationMs: Date.now() - t0,
      fallbackUsed,
      provider: "cognitive-memory",
      metadata: {
        decisionModel: this.decisionEngine.modelName,
        ftsHits: ftsHits.length,
        graphHits: graphClaims.length,
        vecHits: vecHits.length,
        linkedEntities: linkedEntities.map((e) => e.canonicalName),
      },
    };

    if (!req.skipAuditRecord) {
      this.auditStore?.recordRetrieval(funnel);
    }

    return {
      items: selectedItems,
      linkedEntities,
      hasContested: selectedItems.some((i) => i.contestedWarning),
      fallbackUsed,
      funnel,
    };
  }

  // -------------------- Mode C: L1 -> L2 Wiki Coverage Selection --------------------

  async selectWikiSections(req: WikiSectionSelectRequest): Promise<WikiSectionSelectResult> {
    const t0 = Date.now();
    const maxSections = Math.max(1, Math.min(8, req.maxSections ?? 3));

    let candidates: WikiSectionRecord[] = [];
    if (req.pageSlug) {
      candidates = this.store.getWikiPage(req.pageSlug, req.scope).sections;
    } else {
      candidates = this.store.searchWikiSectionsFts(req.query, req.scope, 12).map((h) => h.section);
    }

    if (candidates.length === 0) {
      const funnel: Omit<RetrievalFunnelRecord, "id"> = {
        traceId: req.traceId,
        sessionKey: req.sessionKey,
        tsMs: Date.now(),
        mode: "wiki_select",
        query: req.query,
        allowedScopes: req.scope.allowedRings,
        candidateCount: 0,
        selectedIds: [],
        droppedIds: [],
        candidates: [],
        durationMs: Date.now() - t0,
        fallbackUsed: false,
        provider: "cognitive-memory",
      };
      this.auditStore?.recordRetrieval(funnel);
      return { sections: [], probabilities: {}, fallbackUsed: false, funnel };
    }

    const cov = await this.decisionEngine.selectCoverage(
      req.query,
      candidates.map((s) => ({
        id: s.id,
        heading: `${s.pageSlug} > ${s.heading}`,
        preview: s.content.slice(0, 260),
      })),
      maxSections
    );

    const selectedSet = new Set(cov.selectedIds);
    const selected = candidates.filter((s) => selectedSet.has(s.id));

    const traces: RetrievalCandidateTrace[] = candidates.map((s) => {
      const isSel = selectedSet.has(s.id);
      return {
        id: s.id,
        kind: "wiki_section",
        title: `${s.pageSlug} > ${s.heading}`,
        scope: s.ring,
        decisionScore: cov.probabilities[s.id],
        selected: isSel,
        dropReason: isSel ? undefined : "coverage_not_selected",
      };
    });

    const funnel: Omit<RetrievalFunnelRecord, "id"> = {
      traceId: req.traceId,
      sessionKey: req.sessionKey,
      tsMs: Date.now(),
      mode: "wiki_select",
      query: req.query,
      allowedScopes: req.scope.allowedRings,
      candidateCount: traces.length,
      selectedIds: selected.map((s) => s.id),
      droppedIds: traces
        .filter((t) => !t.selected)
        .map((t) => ({ id: t.id, reason: t.dropReason ?? "dropped" })),
      candidates: traces,
      durationMs: Date.now() - t0,
      fallbackUsed: cov.fallbackUsed,
      provider: "cognitive-memory",
    };

    if (!req.skipAuditRecord) {
      this.auditStore?.recordRetrieval(funnel);
    }

    return {
      sections: selected,
      probabilities: cov.probabilities,
      fallbackUsed: cov.fallbackUsed,
      funnel,
    };
  }

  // -------------------- Layer 1 ContextProvider Adapter --------------------

  /**
   * Adapts this engine into a generic Layer 1 `ContextProvider` that plugs directly
   * into `SessionRuntimeOptions.contextProviders` with zero kernel coupling.
   */
  asContextProvider(
    resolveScope: (req: ContextProviderRequest) => {
      scope: AccessScope;
      chatId?: string;
      senderExternalId?: string;
      senderName?: string;
      messageText?: string;
    } | null
  ): ContextProvider {
    return {
      name: "cognitive-memory",
      buildContext: async (req): Promise<ContextContribution | null> => {
        const resolved = resolveScope(req);
        if (!resolved) return null;
        const hot = await this.compileHotContext({
          scope: resolved.scope,
          traceId: req.traceId,
          sessionKey: req.session.sessionKey,
          chatId: resolved.chatId,
          senderExternalId: resolved.senderExternalId,
          senderName: resolved.senderName,
          messageText: resolved.messageText,
          recordHits: true,
          skipAuditRecord: true,
        });
        if (!hot.text.trim()) {
          return {
            provider: "cognitive-memory",
            retrievalFunnel: hot.funnel,
          };
        }
        return {
          provider: "cognitive-memory",
          text: hot.text,
          metadata: {
            tokenEstimate: hot.tokenEstimate,
            selectedPlaybooks: hot.playbooks.map((p) => p.id),
            selectedCommitments: hot.commitments.map((c) => c.id),
          },
          retrievalFunnel: hot.funnel,
        };
      },
    };
  }
}
