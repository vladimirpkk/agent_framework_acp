import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import type { AuditStore } from "../../kernel/audit-store.js";
import type { RetrievalCandidateTrace, RetrievalFunnelRecord } from "../../kernel/types.js";
import { HeuristicDecisionEngine, type DecisionEngine } from "./decision-engine.js";
import {
  RingViolationError,
  assertValidRing,
  buildRingWhereClause,
  isRingAtLeastAsStrict,
  type AccessScope,
  type VisibilityRing,
} from "./security.js";
import { buildFtsMatchQuery, tokenizeForFts } from "./text-index.js";

// -------------------- Block 2: Memory Notebook (1 table + FTS5) --------------------

/**
 * Three crisp memory kinds with zero overlap with Wiki or Tasks:
 * - `fact`: atomic facts, decisions, schedules, conclusions
 * - `preference`: owner preferences, communication style, behavioral rules
 * - `person_note`: people & module ownership notes (e.g. aliases, "who owns X")
 */
export type MemoryKind = "fact" | "preference" | "person_note";
export type MemoryStatus = "active" | "superseded" | "retracted" | "contested";
export type MemoryVerification = "owner_verified" | "corroborated" | "inferred";

export interface MemoryItem {
  id: string;
  kind: MemoryKind;
  subject: string;
  aliases: string[];
  content: string;
  status: MemoryStatus;
  verification: MemoryVerification;
  ring: VisibilityRing;
  /** Mandatory provenance reference (e.g. msg link, doc URL, or "manual:owner"). */
  sourceRef: string;
  sourceExcerpt: string;
  validFromMs: number;
  validToMs?: number;
  supersededBy?: string;
  tags: string[];
  metadata: Record<string, unknown>;
  createdAtMs: number;
  updatedAtMs: number;
}

export interface CreateMemoryInput {
  id?: string;
  kind: MemoryKind;
  subject?: string;
  aliases?: string[];
  content: string;
  status?: MemoryStatus;
  verification?: MemoryVerification;
  ring: VisibilityRing;
  /** Optional source ring for taint checking (defaults to `ring`). */
  sourceRing?: VisibilityRing;
  /** Explicit Owner opt-in required to write a looser ring than `sourceRing`. */
  explicitOwnerPromotion?: boolean;
  sourceRef: string;
  sourceExcerpt?: string;
  validFromMs?: number;
  tags?: string[];
  metadata?: Record<string, unknown>;
}

export interface RecalledMemoryItem {
  memory: MemoryItem;
  ftsRank: number;
  decisionScore?: number;
  decisionLabel?: string;
  finalScore: number;
  contestedWarning: boolean;
}

export interface MemoryRecallResult {
  items: RecalledMemoryItem[];
  hasContested: boolean;
  fallbackUsed: boolean;
  funnel: Omit<RetrievalFunnelRecord, "id">;
}

const VERIFY_BOOST: Record<MemoryVerification, number> = {
  owner_verified: 1.2,
  corroborated: 1.05,
  inferred: 0.95,
};

export class MemoryStore {
  private readonly db: DatabaseSync;
  private readonly ownsDb: boolean;

  constructor(dbOrPath: DatabaseSync | string = ":memory:") {
    if (typeof dbOrPath === "string") {
      this.db = new DatabaseSync(dbOrPath);
      this.ownsDb = true;
      this.db.exec("PRAGMA journal_mode = WAL;");
    } else {
      this.db = dbOrPath;
      this.ownsDb = false;
    }
    this.initSchema();
  }

  close(): void {
    if (this.ownsDb) this.db.close();
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS memories (
        id TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        subject TEXT NOT NULL DEFAULT '',
        aliases_json TEXT NOT NULL DEFAULT '[]',
        content TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'active',
        verification TEXT NOT NULL DEFAULT 'inferred',
        ring TEXT NOT NULL,
        source_ref TEXT NOT NULL,
        source_excerpt TEXT NOT NULL DEFAULT '',
        valid_from_ms INTEGER NOT NULL,
        valid_to_ms INTEGER,
        superseded_by TEXT,
        tags_json TEXT NOT NULL DEFAULT '[]',
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_memories_ring_status ON memories(ring, status);
      CREATE INDEX IF NOT EXISTS idx_memories_kind ON memories(kind, status);
      CREATE INDEX IF NOT EXISTS idx_memories_subject ON memories(subject);

      CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
        memory_id UNINDEXED,
        tokens
      );
    `);
  }

  add(input: CreateMemoryInput): MemoryItem {
    assertValidRing(input.ring);
    if (!input.content || !input.content.trim()) {
      throw new Error("Memory content is required");
    }
    if (!input.sourceRef || !input.sourceRef.trim()) {
      throw new Error("Memory sourceRef is required (mandatory provenance invariant)");
    }

    if (input.sourceRing) {
      assertValidRing(input.sourceRing);
      if (!input.explicitOwnerPromotion && !isRingAtLeastAsStrict(input.ring, input.sourceRing)) {
        throw new RingViolationError(
          `Taint violation: cannot assign ring '${input.ring}' looser than sourceRing '${input.sourceRing}' without explicitOwnerPromotion`
        );
      }
    }

    const id = input.id ?? `mem_${randomUUID().slice(0, 12)}`;
    const now = Date.now();
    const subject = (input.subject ?? "").trim();
    const aliases = (input.aliases ?? []).map((a) => a.trim()).filter(Boolean);
    const tags = (input.tags ?? []).map((t) => t.trim()).filter(Boolean);

    this.db
      .prepare(
        `
        INSERT INTO memories (
          id, kind, subject, aliases_json, content, status, verification, ring,
          source_ref, source_excerpt, valid_from_ms, valid_to_ms, superseded_by,
          tags_json, metadata_json, created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?)
        `
      )
      .run(
        id,
        input.kind,
        subject,
        JSON.stringify(aliases),
        input.content.trim(),
        input.status ?? "active",
        input.verification ?? "inferred",
        input.ring,
        input.sourceRef.trim(),
        (input.sourceExcerpt ?? input.content).trim(),
        input.validFromMs ?? now,
        JSON.stringify(tags),
        JSON.stringify(input.metadata ?? {}),
        now,
        now
      );

    this.indexFts(id, subject, aliases, input.content, tags);
    return this.getUnchecked(id)!;
  }

  /** Bi-temporal supersede: closes old memory's validity window and creates the replacement. */
  supersede(oldId: string, replacement: CreateMemoryInput): { oldItem: MemoryItem; newItem: MemoryItem } {
    const old = this.getUnchecked(oldId);
    if (!old) throw new Error(`Memory not found: ${oldId}`);

    const now = Date.now();
    const newItem = this.add({
      ...replacement,
      subject: replacement.subject ?? old.subject,
      aliases: replacement.aliases ?? old.aliases,
      validFromMs: replacement.validFromMs ?? now,
    });

    this.db
      .prepare(
        `
        UPDATE memories
        SET status = 'superseded',
            valid_to_ms = COALESCE(valid_to_ms, ?),
            superseded_by = ?,
            updated_at_ms = ?
        WHERE id = ?
        `
      )
      .run(now, newItem.id, now, oldId);

    return { oldItem: this.getUnchecked(oldId)!, newItem };
  }

  update(
    id: string,
    patch: {
      content?: string;
      subject?: string;
      aliases?: string[];
      status?: MemoryStatus;
      verification?: MemoryVerification;
      tags?: string[];
      metadata?: Record<string, unknown>;
    }
  ): MemoryItem | null {
    const cur = this.getUnchecked(id);
    if (!cur) return null;
    const now = Date.now();
    const content = patch.content !== undefined ? patch.content.trim() : cur.content;
    const subject = patch.subject !== undefined ? patch.subject.trim() : cur.subject;
    const aliases = patch.aliases ?? cur.aliases;
    const tags = patch.tags ?? cur.tags;
    const metadata = patch.metadata ? { ...cur.metadata, ...patch.metadata } : cur.metadata;

    this.db
      .prepare(
        `
        UPDATE memories
        SET content = ?, subject = ?, aliases_json = ?, status = ?, verification = ?,
            tags_json = ?, metadata_json = ?, updated_at_ms = ?
        WHERE id = ?
        `
      )
      .run(
        content,
        subject,
        JSON.stringify(aliases),
        patch.status ?? cur.status,
        patch.verification ?? cur.verification,
        JSON.stringify(tags),
        JSON.stringify(metadata),
        now,
        id
      );

    this.indexFts(id, subject, aliases, content, tags);
    return this.getUnchecked(id);
  }

  promoteRing(id: string, targetRing: VisibilityRing, actorId: string): MemoryItem | null {
    assertValidRing(targetRing);
    const cur = this.getUnchecked(id);
    if (!cur) return null;
    const history = Array.isArray(cur.metadata.ringHistory) ? [...(cur.metadata.ringHistory as unknown[])] : [];
    history.push({ from: cur.ring, to: targetRing, actorId, tsMs: Date.now() });
    this.db
      .prepare("UPDATE memories SET ring = ?, metadata_json = ?, updated_at_ms = ? WHERE id = ?")
      .run(targetRing, JSON.stringify({ ...cur.metadata, ringHistory: history }), Date.now(), id);
    return this.getUnchecked(id);
  }

  get(id: string, scope: AccessScope): MemoryItem | null {
    const acl = buildRingWhereClause(scope);
    const row = this.db
      .prepare(`SELECT * FROM memories WHERE id = ? AND ${acl.sql}`)
      .get(id, ...acl.params) as Record<string, unknown> | undefined;
    return row ? rowToMemory(row) : null;
  }

  list(
    filter: {
      kind?: MemoryKind;
      status?: MemoryStatus | MemoryStatus[];
      subject?: string;
      query?: string;
      limit?: number;
    } = {},
    scope: AccessScope
  ): MemoryItem[] {
    const acl = buildRingWhereClause(scope);
    const clauses: string[] = [acl.sql];
    const params: (string | number)[] = [...acl.params];

    if (filter.kind) {
      clauses.push("kind = ?");
      params.push(filter.kind);
    }
    if (filter.status) {
      const statuses = Array.isArray(filter.status) ? filter.status : [filter.status];
      clauses.push(`status IN (${statuses.map(() => "?").join(", ")})`);
      params.push(...statuses);
    }
    if (filter.subject) {
      clauses.push("subject = ?");
      params.push(filter.subject);
    }
    if (filter.query && filter.query.trim()) {
      const like = `%${filter.query.trim()}%`;
      clauses.push("(content LIKE ? OR subject LIKE ? OR aliases_json LIKE ? OR tags_json LIKE ?)");
      params.push(like, like, like, like);
    }

    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const rows = this.db
      .prepare(`SELECT * FROM memories WHERE ${clauses.join(" AND ")} ORDER BY updated_at_ms DESC LIMIT ?`)
      .all(...params, limit) as Array<Record<string, unknown>>;
    return rows.map(rowToMemory);
  }

  /**
   * Clean 2-stage recall:
   * 1. SQL 4-Ring hard filter + CJK/EN FTS5 BM25
   * 2. Pluggable DecisionEngine (`gpt-6-luna`) semantic rerank + relevance floor cutoff
   */
  async recall(args: {
    query: string;
    scope: AccessScope;
    limit?: number;
    kind?: MemoryKind;
    includeHistorical?: boolean;
    decisionEngine?: DecisionEngine;
    minDecisionScore?: number;
    skipDecisionRerank?: boolean;
    auditStore?: AuditStore;
    traceId?: string;
    sessionKey?: string;
    simulate?: boolean;
  }): Promise<MemoryRecallResult> {
    const t0 = Date.now();
    const limit = Math.max(1, Math.min(30, args.limit ?? 8));
    const minScore = args.minDecisionScore ?? 0.2;
    const mode = args.simulate ? "simulate" : "active_recall";

    const acl = buildRingWhereClause(args.scope, "m.ring");
    const matchExpr = buildFtsMatchQuery(args.query);
    if (acl.sql === "1 = 0" || !matchExpr) {
      const funnel: Omit<RetrievalFunnelRecord, "id"> = {
        traceId: args.traceId,
        sessionKey: args.sessionKey,
        tsMs: Date.now(),
        mode,
        query: args.query,
        allowedScopes: args.scope.allowedRings,
        candidateCount: 0,
        selectedIds: [],
        droppedIds: [],
        candidates: [],
        durationMs: Date.now() - t0,
        fallbackUsed: false,
        provider: "memory",
      };
      args.auditStore?.recordRetrieval(funnel);
      return { items: [], hasContested: false, fallbackUsed: false, funnel };
    }

    const statusSql = args.includeHistorical
      ? "m.status IN ('active', 'contested', 'superseded')"
      : "m.status IN ('active', 'contested')";
    const kindSql = args.kind ? "AND m.kind = ?" : "";
    const kindParams = args.kind ? [args.kind] : [];

    const rows = this.db
      .prepare(
        `
        SELECT m.*, bm25(memories_fts) AS bm25_score
        FROM memories_fts f
        INNER JOIN memories m ON m.id = f.memory_id
        WHERE memories_fts MATCH ?
          AND ${acl.sql}
          AND ${statusSql}
          ${kindSql}
        ORDER BY bm25_score ASC
        LIMIT 20
        `
      )
      .all(matchExpr, ...acl.params, ...kindParams) as Array<Record<string, unknown>>;

    const ftsCandidates = rows.map((r, idx) => ({
      memory: rowToMemory(r),
      ftsRank: idx + 1,
    }));

    const engine = args.decisionEngine ?? new HeuristicDecisionEngine();
    let fallbackUsed = false;
    const decById = new Map<string, { score: number; label: string }>();

    if (!args.skipDecisionRerank && ftsCandidates.length > 0) {
      const topN = ftsCandidates.slice(0, 12);
      const res = await engine.scoreRelevance(
        args.query,
        topN.map((c) => ({
          id: c.memory.id,
          text: c.memory.content,
          meta: `${c.memory.kind}${c.memory.subject ? ` subject=${c.memory.subject}` : ""}${c.memory.aliases.length ? ` aliases=${c.memory.aliases.join(",")}` : ""}`,
        }))
      );
      fallbackUsed = res.fallbackUsed;
      for (const s of res.scores) decById.set(s.id, { score: s.score, label: s.label });
    }

    const ranked = ftsCandidates
      .map((c) => {
        const dec = decById.get(c.memory.id);
        const ftsNorm = 1 / (1 + 0.15 * (c.ftsRank - 1));
        const verifyMul = VERIFY_BOOST[c.memory.verification] ?? 1.0;
        const statusMul = c.memory.status === "superseded" ? 0.5 : 1.0;
        const baseScore = ftsNorm * verifyMul * statusMul;
        const finalScore = dec !== undefined ? 0.7 * dec.score + 0.3 * Math.min(1, baseScore) : baseScore;
        return { ...c, dec, finalScore };
      })
      .sort((a, b) => b.finalScore - a.finalScore);

    const items: RecalledMemoryItem[] = [];
    const traces: RetrievalCandidateTrace[] = [];

    for (const r of ranked) {
      let dropReason: string | undefined;
      if (r.dec && (r.dec.label === "irrelevant" || r.dec.score < minScore)) {
        dropReason = `below_relevance_floor(${r.dec.label}:${r.dec.score})`;
      } else if (items.length >= limit) {
        dropReason = "top_k_cap";
      }

      const selected = !dropReason;
      if (selected) {
        items.push({
          memory: r.memory,
          ftsRank: r.ftsRank,
          decisionScore: r.dec?.score,
          decisionLabel: r.dec?.label,
          finalScore: Number(r.finalScore.toFixed(4)),
          contestedWarning: r.memory.status === "contested",
        });
      }
      traces.push({
        id: r.memory.id,
        kind: `memory:${r.memory.kind}`,
        title: r.memory.content.slice(0, 120),
        scope: r.memory.ring,
        ftsRank: r.ftsRank,
        decisionScore: r.dec?.score,
        decisionLabel: r.dec?.label,
        selected,
        dropReason,
      });
    }

    const funnel: Omit<RetrievalFunnelRecord, "id"> = {
      traceId: args.traceId,
      sessionKey: args.sessionKey,
      tsMs: Date.now(),
      mode,
      query: args.query,
      allowedScopes: args.scope.allowedRings,
      candidateCount: traces.length,
      selectedIds: items.map((i) => i.memory.id),
      droppedIds: traces.filter((t) => !t.selected).map((t) => ({ id: t.id, reason: t.dropReason ?? "dropped" })),
      candidates: traces,
      durationMs: Date.now() - t0,
      fallbackUsed,
      provider: "memory",
      metadata: { decisionModel: engine.modelName },
    };
    args.auditStore?.recordRetrieval(funnel);

    return {
      items,
      hasContested: items.some((i) => i.contestedWarning),
      fallbackUsed,
      funnel,
    };
  }

  countByStatus(): Record<string, number> {
    const rows = this.db
      .prepare("SELECT status, COUNT(*) AS cnt FROM memories GROUP BY status")
      .all() as Array<{ status: string; cnt: number }>;
    const out: Record<string, number> = {};
    for (const r of rows) out[String(r.status)] = Number(r.cnt ?? 0);
    return out;
  }

  private indexFts(id: string, subject: string, aliases: string[], content: string, tags: string[]): void {
    const tokens = tokenizeForFts(`${subject} ${aliases.join(" ")} ${content} ${tags.join(" ")}`);
    this.db.prepare("DELETE FROM memories_fts WHERE memory_id = ?").run(id);
    if (tokens) {
      this.db.prepare("INSERT INTO memories_fts (memory_id, tokens) VALUES (?, ?)").run(id, tokens);
    }
  }

  private getUnchecked(id: string): MemoryItem | null {
    const row = this.db.prepare("SELECT * FROM memories WHERE id = ?").get(id) as Record<string, unknown> | undefined;
    return row ? rowToMemory(row) : null;
  }
}

function safeJsonObj(raw: unknown): Record<string, unknown> {
  if (typeof raw !== "string" || !raw) return {};
  try {
    const p = JSON.parse(raw);
    return p && typeof p === "object" && !Array.isArray(p) ? (p as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

function safeJsonArr<T>(raw: unknown): T[] {
  if (typeof raw !== "string" || !raw) return [];
  try {
    const p = JSON.parse(raw);
    return Array.isArray(p) ? (p as T[]) : [];
  } catch {
    return [];
  }
}

function rowToMemory(r: Record<string, unknown>): MemoryItem {
  return {
    id: String(r.id ?? ""),
    kind: String(r.kind ?? "fact") as MemoryKind,
    subject: String(r.subject ?? ""),
    aliases: safeJsonArr<string>(r.aliases_json),
    content: String(r.content ?? ""),
    status: String(r.status ?? "active") as MemoryStatus,
    verification: String(r.verification ?? "inferred") as MemoryVerification,
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    sourceRef: String(r.source_ref ?? ""),
    sourceExcerpt: String(r.source_excerpt ?? ""),
    validFromMs: Number(r.valid_from_ms ?? 0),
    validToMs: r.valid_to_ms !== null && r.valid_to_ms !== undefined ? Number(r.valid_to_ms) : undefined,
    supersededBy: r.superseded_by ? String(r.superseded_by) : undefined,
    tags: safeJsonArr<string>(r.tags_json),
    metadata: safeJsonObj(r.metadata_json),
    createdAtMs: Number(r.created_at_ms ?? 0),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
  };
}
