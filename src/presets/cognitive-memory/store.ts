import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { buildFtsMatchQuery, normalizeAlias, tokenizeForFts } from "./text-index.js";
import {
  computeTaintedRing,
  isRingAtLeastAsStrict,
  isValidVisibilityRing,
  type AccessScope,
  type ClaimCategory,
  type ClaimRecord,
  type ClaimStatus,
  type CognitiveStats,
  type CommitmentPriority,
  type CommitmentRecord,
  type CommitmentStatus,
  type EmbeddingSearchHit,
  type EmbeddingTargetKind,
  type EntityAliasRecord,
  type EntityKind,
  type EntityRecord,
  type EvidenceRecord,
  type EvidenceSourceKind,
  type PlaybookExample,
  type PlaybookRecord,
  type PlaybookStatus,
  type RelationRecord,
  type VerificationLevel,
  type VisibilityRing,
  type WikiPageRecord,
  type WikiSectionRecord,
} from "./types.js";

export class RingViolationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RingViolationError";
  }
}

export interface CreateClaimInput {
  id?: string;
  category: ClaimCategory;
  subjectEntityId?: string;
  objectEntityId?: string;
  statement: string;
  status?: ClaimStatus;
  verification?: VerificationLevel;
  confidence?: number;
  salience?: number;
  ring?: VisibilityRing;
  validFromMs?: number;
  validToMs?: number;
  tags?: string[];
  evidenceIds?: string[];
  /** Convenience: auto-create an Evidence row if `evidenceIds` is not supplied. */
  inlineEvidence?: Omit<EvidenceRecord, "id" | "capturedAtMs" | "metadata"> & {
    capturedAtMs?: number;
    metadata?: Record<string, unknown>;
  };
  /** Must be true to explicitly allow a looser ring than its source evidence (Owner promotion). */
  explicitOwnerPromotion?: boolean;
  metadata?: Record<string, unknown>;
}

export interface CreateCommitmentInput {
  id?: string;
  title: string;
  detail?: string;
  status?: CommitmentStatus;
  priority?: CommitmentPriority;
  assigneeEntityId?: string;
  requesterEntityId?: string;
  projectEntityId?: string;
  chatId?: string;
  dueAtMs?: number;
  dedupeKey?: string;
  ring: VisibilityRing;
  verification?: VerificationLevel;
  evidenceIds?: string[];
  metadata?: Record<string, unknown>;
  /** Set true only when Owner explicitly reopens a tombstoned commitment. */
  forceReopen?: boolean;
}

export interface FtsHit {
  id: string;
  bm25: number;
  rank: number;
}

export interface GraphNeighborHit {
  entityId: string;
  hop: 1 | 2;
  weight: number;
  viaRelationType: string;
}

/**
 * SQLite WAL + FTS5 + 2-Hop Graph + Float32 Vector Cognitive Substrate.
 *
 * Security Invariants:
 * 1. Every read/search enforces SQL `WHERE ring IN (...)` via `buildRingClause(scope)`.
 *    Empty `allowedRings` evaluates to `1 = 0` (fail-closed).
 * 2. Every Claim must link to >= 1 Evidence record and inherits taint (`computeTaintedRing`)
 *    so derived facts can NEVER silently leak into a looser Visibility Ring.
 * 3. Completed/cancelled Commitments write tombstones so background extractors NEVER
 *    resurrect finished todos.
 */
export class CognitiveStore {
  private readonly db: DatabaseSync;
  private readonly ownsDb: boolean;

  constructor(dbOrPath: DatabaseSync | string = ":memory:") {
    if (typeof dbOrPath === "string") {
      this.db = new DatabaseSync(dbOrPath);
      this.ownsDb = true;
      this.db.exec("PRAGMA journal_mode = WAL;");
      this.db.exec("PRAGMA synchronous = NORMAL;");
      this.db.exec("PRAGMA foreign_keys = ON;");
    } else {
      this.db = dbOrPath;
      this.ownsDb = false;
      this.db.exec("PRAGMA foreign_keys = ON;");
    }
    this.initSchema();
  }

  getDatabase(): DatabaseSync {
    return this.db;
  }

  close(): void {
    if (this.ownsDb) {
      this.db.close();
    }
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS cog_entities (
        id TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        canonical_name TEXT NOT NULL,
        external_id TEXT,
        summary TEXT NOT NULL DEFAULT '',
        ring TEXT NOT NULL DEFAULT 'team_shared',
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_cog_entities_kind ON cog_entities(kind);
      CREATE INDEX IF NOT EXISTS idx_cog_entities_ext ON cog_entities(external_id);
      CREATE INDEX IF NOT EXISTS idx_cog_entities_ring ON cog_entities(ring);

      CREATE TABLE IF NOT EXISTS cog_entity_aliases (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        entity_id TEXT NOT NULL REFERENCES cog_entities(id) ON DELETE CASCADE,
        alias TEXT NOT NULL,
        normalized_alias TEXT NOT NULL,
        source TEXT,
        created_at_ms INTEGER NOT NULL,
        UNIQUE(entity_id, normalized_alias)
      );
      CREATE INDEX IF NOT EXISTS idx_cog_aliases_norm ON cog_entity_aliases(normalized_alias);

      CREATE TABLE IF NOT EXISTS cog_evidence (
        id TEXT PRIMARY KEY,
        source_kind TEXT NOT NULL,
        source_uri TEXT,
        source_ref TEXT,
        chat_id TEXT,
        excerpt TEXT NOT NULL,
        author_id TEXT,
        author_name TEXT,
        sec_label TEXT,
        ring TEXT NOT NULL,
        captured_at_ms INTEGER NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}'
      );
      CREATE INDEX IF NOT EXISTS idx_cog_evidence_ring ON cog_evidence(ring);
      CREATE INDEX IF NOT EXISTS idx_cog_evidence_ref ON cog_evidence(source_ref);

      CREATE TABLE IF NOT EXISTS cog_relations (
        id TEXT PRIMARY KEY,
        src_entity_id TEXT NOT NULL REFERENCES cog_entities(id) ON DELETE CASCADE,
        relation_type TEXT NOT NULL,
        dst_entity_id TEXT NOT NULL REFERENCES cog_entities(id) ON DELETE CASCADE,
        weight REAL NOT NULL DEFAULT 1.0,
        ring TEXT NOT NULL,
        valid_from_ms INTEGER NOT NULL,
        valid_to_ms INTEGER,
        evidence_id TEXT REFERENCES cog_evidence(id) ON DELETE SET NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_cog_rel_src ON cog_relations(src_entity_id, ring);
      CREATE INDEX IF NOT EXISTS idx_cog_rel_dst ON cog_relations(dst_entity_id, ring);

      CREATE TABLE IF NOT EXISTS cog_claims (
        id TEXT PRIMARY KEY,
        category TEXT NOT NULL,
        subject_entity_id TEXT REFERENCES cog_entities(id) ON DELETE SET NULL,
        object_entity_id TEXT REFERENCES cog_entities(id) ON DELETE SET NULL,
        statement TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'active',
        verification TEXT NOT NULL DEFAULT 'inferred',
        confidence REAL NOT NULL DEFAULT 0.7,
        salience REAL NOT NULL DEFAULT 0.5,
        ring TEXT NOT NULL,
        valid_from_ms INTEGER NOT NULL,
        valid_to_ms INTEGER,
        superseded_by TEXT,
        tags_json TEXT NOT NULL DEFAULT '[]',
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_cog_claims_ring_status ON cog_claims(ring, status);
      CREATE INDEX IF NOT EXISTS idx_cog_claims_subject ON cog_claims(subject_entity_id, status);
      CREATE INDEX IF NOT EXISTS idx_cog_claims_object ON cog_claims(object_entity_id, status);

      CREATE TABLE IF NOT EXISTS cog_claim_evidence (
        claim_id TEXT NOT NULL REFERENCES cog_claims(id) ON DELETE CASCADE,
        evidence_id TEXT NOT NULL REFERENCES cog_evidence(id) ON DELETE CASCADE,
        PRIMARY KEY (claim_id, evidence_id)
      );

      CREATE TABLE IF NOT EXISTS cog_commitments (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        detail TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'open',
        priority TEXT NOT NULL DEFAULT 'p2',
        assignee_entity_id TEXT REFERENCES cog_entities(id) ON DELETE SET NULL,
        requester_entity_id TEXT REFERENCES cog_entities(id) ON DELETE SET NULL,
        project_entity_id TEXT REFERENCES cog_entities(id) ON DELETE SET NULL,
        chat_id TEXT,
        due_at_ms INTEGER,
        dedupe_key TEXT,
        ring TEXT NOT NULL,
        verification TEXT NOT NULL DEFAULT 'inferred',
        evidence_ids_json TEXT NOT NULL DEFAULT '[]',
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        closed_at_ms INTEGER
      );
      CREATE INDEX IF NOT EXISTS idx_cog_commit_ring_status ON cog_commitments(ring, status);
      CREATE INDEX IF NOT EXISTS idx_cog_commit_dedupe ON cog_commitments(dedupe_key);

      CREATE TABLE IF NOT EXISTS cog_commitment_tombstones (
        dedupe_key TEXT PRIMARY KEY,
        commitment_id TEXT NOT NULL,
        final_status TEXT NOT NULL,
        reason TEXT,
        closed_at_ms INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS cog_playbooks (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        scope TEXT NOT NULL DEFAULT 'global',
        trigger_conditions_json TEXT NOT NULL DEFAULT '[]',
        instructions TEXT NOT NULL,
        examples_json TEXT NOT NULL DEFAULT '[]',
        ring TEXT NOT NULL DEFAULT 'owner_private',
        verification TEXT NOT NULL DEFAULT 'inferred',
        status TEXT NOT NULL DEFAULT 'active',
        hit_count INTEGER NOT NULL DEFAULT 0,
        owner_override_count INTEGER NOT NULL DEFAULT 0,
        last_hit_at_ms INTEGER,
        evidence_ids_json TEXT NOT NULL DEFAULT '[]',
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_cog_playbooks_ring_status ON cog_playbooks(ring, status);

      CREATE TABLE IF NOT EXISTS cog_wiki_pages (
        slug TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        category TEXT NOT NULL DEFAULT 'topics',
        entity_id TEXT REFERENCES cog_entities(id) ON DELETE SET NULL,
        ring TEXT NOT NULL DEFAULT 'team_shared',
        human_locked INTEGER NOT NULL DEFAULT 0,
        summary TEXT NOT NULL DEFAULT '',
        file_path TEXT,
        content_hash TEXT NOT NULL DEFAULT '',
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_cog_wiki_pages_ring ON cog_wiki_pages(ring);

      CREATE TABLE IF NOT EXISTS cog_wiki_sections (
        id TEXT PRIMARY KEY,
        page_slug TEXT NOT NULL REFERENCES cog_wiki_pages(slug) ON DELETE CASCADE,
        heading TEXT NOT NULL,
        level INTEGER NOT NULL DEFAULT 2,
        section_order INTEGER NOT NULL DEFAULT 0,
        content TEXT NOT NULL,
        ring TEXT NOT NULL,
        human_locked INTEGER NOT NULL DEFAULT 0,
        token_estimate INTEGER NOT NULL DEFAULT 0,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_cog_wiki_sec_page ON cog_wiki_sections(page_slug, section_order);
      CREATE INDEX IF NOT EXISTS idx_cog_wiki_sec_ring ON cog_wiki_sections(ring);

      CREATE TABLE IF NOT EXISTS cog_embeddings (
        target_kind TEXT NOT NULL,
        target_id TEXT NOT NULL,
        model TEXT NOT NULL,
        dimensions INTEGER NOT NULL,
        ring TEXT NOT NULL,
        vector_blob BLOB NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        PRIMARY KEY (target_kind, target_id, model)
      );
      CREATE INDEX IF NOT EXISTS idx_cog_emb_kind_ring ON cog_embeddings(target_kind, ring);

      CREATE VIRTUAL TABLE IF NOT EXISTS cog_claims_fts USING fts5(
        claim_id UNINDEXED,
        tokens
      );

      CREATE VIRTUAL TABLE IF NOT EXISTS cog_wiki_fts USING fts5(
        section_id UNINDEXED,
        page_slug UNINDEXED,
        tokens
      );
    `);
  }

  // -------------------- SQL Hard ACL Helper --------------------

  private buildRingClause(scope: AccessScope, column = "ring"): { sql: string; params: string[] } {
    const validRings = (scope?.allowedRings ?? []).filter((r) => isValidVisibilityRing(r));
    if (validRings.length === 0) {
      return { sql: "1 = 0", params: [] };
    }
    const placeholders = validRings.map(() => "?").join(", ");
    return {
      sql: `${column} IN (${placeholders})`,
      params: validRings,
    };
  }

  // -------------------- Entities & Aliases --------------------

  upsertEntity(input: {
    id?: string;
    kind: EntityKind;
    canonicalName: string;
    externalId?: string;
    summary?: string;
    ring?: VisibilityRing;
    aliases?: string[];
    metadata?: Record<string, unknown>;
  }): EntityRecord {
    const now = Date.now();
    const ring = input.ring ?? "team_shared";
    if (!isValidVisibilityRing(ring)) {
      throw new RingViolationError(`Invalid visibility ring: ${ring}`);
    }

    let id = input.id;
    if (!id && input.externalId) {
      const existing = this.db
        .prepare("SELECT id FROM cog_entities WHERE external_id = ? AND kind = ?")
        .get(input.externalId, input.kind) as { id?: string } | undefined;
      if (existing?.id) id = existing.id;
    }
    id = id ?? `ent_${randomUUID().slice(0, 12)}`;

    this.db
      .prepare(
        `
        INSERT INTO cog_entities (
          id, kind, canonical_name, external_id, summary, ring, metadata_json, created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          kind = excluded.kind,
          canonical_name = excluded.canonical_name,
          external_id = COALESCE(excluded.external_id, cog_entities.external_id),
          summary = CASE WHEN excluded.summary != '' THEN excluded.summary ELSE cog_entities.summary END,
          ring = excluded.ring,
          metadata_json = excluded.metadata_json,
          updated_at_ms = excluded.updated_at_ms
        `
      )
      .run(
        id,
        input.kind,
        input.canonicalName.trim(),
        input.externalId ?? null,
        input.summary ?? "",
        ring,
        JSON.stringify(input.metadata ?? {}),
        now,
        now
      );

    // Always register canonicalName as an alias for uniform resolution
    this.addEntityAlias(id, input.canonicalName.trim(), "canonical");
    for (const alias of input.aliases ?? []) {
      if (alias.trim()) {
        this.addEntityAlias(id, alias.trim(), "seed");
      }
    }

    return this.getEntityUnchecked(id)!;
  }

  addEntityAlias(entityId: string, alias: string, source?: string): EntityAliasRecord {
    const norm = normalizeAlias(alias);
    const now = Date.now();
    this.db
      .prepare(
        `
        INSERT OR IGNORE INTO cog_entity_aliases (entity_id, alias, normalized_alias, source, created_at_ms)
        VALUES (?, ?, ?, ?, ?)
        `
      )
      .run(entityId, alias.trim(), norm, source ?? null, now);

    const row = this.db
      .prepare("SELECT * FROM cog_entity_aliases WHERE entity_id = ? AND normalized_alias = ?")
      .get(entityId, norm) as Record<string, unknown>;
    return rowToAlias(row);
  }

  getEntity(id: string, scope: AccessScope): EntityRecord | null {
    const acl = this.buildRingClause(scope);
    const row = this.db
      .prepare(`SELECT * FROM cog_entities WHERE id = ? AND ${acl.sql}`)
      .get(id, ...acl.params) as Record<string, unknown> | undefined;
    return row ? rowToEntity(row) : null;
  }

  getEntityByExternalId(externalId: string, scope: AccessScope): EntityRecord | null {
    const acl = this.buildRingClause(scope);
    const row = this.db
      .prepare(`SELECT * FROM cog_entities WHERE external_id = ? AND ${acl.sql} LIMIT 1`)
      .get(externalId, ...acl.params) as Record<string, unknown> | undefined;
    return row ? rowToEntity(row) : null;
  }

  listEntities(
    filter: { kind?: EntityKind; query?: string; limit?: number } = {},
    scope: AccessScope
  ): EntityRecord[] {
    const acl = this.buildRingClause(scope);
    const clauses: string[] = [acl.sql];
    const params: (string | number)[] = [...acl.params];

    if (filter.kind) {
      clauses.push("kind = ?");
      params.push(filter.kind);
    }
    if (filter.query && filter.query.trim()) {
      const like = `%${filter.query.trim()}%`;
      clauses.push("(canonical_name LIKE ? OR summary LIKE ? OR external_id LIKE ?)");
      params.push(like, like, like);
    }

    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const rows = this.db
      .prepare(
        `SELECT * FROM cog_entities WHERE ${clauses.join(" AND ")} ORDER BY updated_at_ms DESC LIMIT ?`
      )
      .all(...params, limit) as Array<Record<string, unknown>>;
    return rows.map(rowToEntity);
  }

  listEntityAliases(entityId: string): EntityAliasRecord[] {
    const rows = this.db
      .prepare("SELECT * FROM cog_entity_aliases WHERE entity_id = ? ORDER BY id ASC")
      .all(entityId) as Array<Record<string, unknown>>;
    return rows.map(rowToAlias);
  }

  resolveEntity(mention: string, scope: AccessScope): EntityRecord | null {
    const norm = normalizeAlias(mention);
    if (!norm) return null;
    const acl = this.buildRingClause(scope, "e.ring");
    const row = this.db
      .prepare(
        `
        SELECT e.* FROM cog_entities e
        INNER JOIN cog_entity_aliases a ON a.entity_id = e.id
        WHERE a.normalized_alias = ? AND ${acl.sql}
        ORDER BY e.updated_at_ms DESC
        LIMIT 1
        `
      )
      .get(norm, ...acl.params) as Record<string, unknown> | undefined;
    return row ? rowToEntity(row) : null;
  }

  /**
   * Scans input text against all aliases visible under `scope` to link mentioned entities.
   */
  findEntitiesInText(text: string, scope: AccessScope, limit = 12): EntityRecord[] {
    const normText = normalizeAlias(text);
    if (!normText) return [];
    const acl = this.buildRingClause(scope, "e.ring");
    const rows = this.db
      .prepare(
        `
        SELECT DISTINCT e.*, a.normalized_alias
        FROM cog_entities e
        INNER JOIN cog_entity_aliases a ON a.entity_id = e.id
        WHERE ${acl.sql} AND LENGTH(a.normalized_alias) >= 2
        `
      )
      .all(...acl.params) as Array<Record<string, unknown>>;

    const matchedById = new Map<string, { entity: EntityRecord; bestLen: number }>();
    for (const r of rows) {
      const alias = String(r.normalized_alias ?? "");
      if (!alias) continue;
      if (normText.includes(alias)) {
        const ent = rowToEntity(r);
        const prev = matchedById.get(ent.id);
        if (!prev || alias.length > prev.bestLen) {
          matchedById.set(ent.id, { entity: ent, bestLen: alias.length });
        }
      }
    }

    return [...matchedById.values()]
      .sort((a, b) => b.bestLen - a.bestLen)
      .slice(0, limit)
      .map((x) => x.entity);
  }

  // -------------------- Relations & 2-Hop Graph --------------------

  upsertRelation(input: {
    id?: string;
    srcEntityId: string;
    relationType: string;
    dstEntityId: string;
    weight?: number;
    ring: VisibilityRing;
    validFromMs?: number;
    validToMs?: number;
    evidenceId?: string;
    metadata?: Record<string, unknown>;
  }): RelationRecord {
    if (!isValidVisibilityRing(input.ring)) {
      throw new RingViolationError(`Invalid visibility ring: ${input.ring}`);
    }
    const id = input.id ?? `rel_${randomUUID().slice(0, 12)}`;
    const now = Date.now();
    this.db
      .prepare(
        `
        INSERT INTO cog_relations (
          id, src_entity_id, relation_type, dst_entity_id, weight, ring,
          valid_from_ms, valid_to_ms, evidence_id, metadata_json, created_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          weight = excluded.weight,
          ring = excluded.ring,
          valid_to_ms = excluded.valid_to_ms,
          metadata_json = excluded.metadata_json
        `
      )
      .run(
        id,
        input.srcEntityId,
        input.relationType,
        input.dstEntityId,
        input.weight ?? 1.0,
        input.ring,
        input.validFromMs ?? now,
        input.validToMs ?? null,
        input.evidenceId ?? null,
        JSON.stringify(input.metadata ?? {}),
        now
      );

    const row = this.db
      .prepare("SELECT * FROM cog_relations WHERE id = ?")
      .get(id) as Record<string, unknown>;
    return rowToRelation(row);
  }

  /**
   * 1-Hop and 2-Hop undirected entity graph expansion strictly filtered by SQL 4-Ring ACL.
   */
  getGraphNeighbors(
    seedEntityIds: string[],
    scope: AccessScope,
    maxHops: 1 | 2 = 2,
    atTimeMs = Date.now()
  ): GraphNeighborHit[] {
    if (seedEntityIds.length === 0) return [];
    const acl = this.buildRingClause(scope, "ring");
    if (acl.sql === "1 = 0") return [];

    const seedSet = new Set(seedEntityIds);
    const best = new Map<string, GraphNeighborHit>();

    const expandOneHop = (frontier: string[], hop: 1 | 2): string[] => {
      if (frontier.length === 0) return [];
      const ph = frontier.map(() => "?").join(", ");
      const rows = this.db
        .prepare(
          `
          SELECT src_entity_id, dst_entity_id, relation_type, weight
          FROM cog_relations
          WHERE ${acl.sql}
            AND valid_from_ms <= ?
            AND (valid_to_ms IS NULL OR valid_to_ms > ?)
            AND (src_entity_id IN (${ph}) OR dst_entity_id IN (${ph}))
          `
        )
        .all(...acl.params, atTimeMs, atTimeMs, ...frontier, ...frontier) as Array<
        Record<string, unknown>
      >;

      const nextFrontier: string[] = [];
      for (const r of rows) {
        const src = String(r.src_entity_id);
        const dst = String(r.dst_entity_id);
        const relType = String(r.relation_type);
        const weight = Number(r.weight ?? 1) * (hop === 1 ? 1.0 : 0.55);

        for (const candidate of [src, dst]) {
          if (seedSet.has(candidate)) continue;
          const prev = best.get(candidate);
          if (!prev || weight > prev.weight) {
            best.set(candidate, { entityId: candidate, hop, weight, viaRelationType: relType });
            if (hop === 1) nextFrontier.push(candidate);
          }
        }
      }
      return nextFrontier;
    };

    const hop1Frontier = expandOneHop(seedEntityIds, 1);
    if (maxHops === 2 && hop1Frontier.length > 0) {
      expandOneHop(hop1Frontier, 2);
    }

    return [...best.values()].sort((a, b) => b.weight - a.weight);
  }

  // -------------------- Evidence --------------------

  addEvidence(input: {
    id?: string;
    sourceKind: EvidenceSourceKind;
    sourceUri?: string;
    sourceRef?: string;
    chatId?: string;
    excerpt: string;
    authorId?: string;
    authorName?: string;
    secLabel?: string;
    ring: VisibilityRing;
    capturedAtMs?: number;
    metadata?: Record<string, unknown>;
  }): EvidenceRecord {
    if (!isValidVisibilityRing(input.ring)) {
      throw new RingViolationError(`Invalid visibility ring: ${input.ring}`);
    }
    const id = input.id ?? `ev_${randomUUID().slice(0, 12)}`;
    const capturedAtMs = input.capturedAtMs ?? Date.now();
    this.db
      .prepare(
        `
        INSERT INTO cog_evidence (
          id, source_kind, source_uri, source_ref, chat_id, excerpt,
          author_id, author_name, sec_label, ring, captured_at_ms, metadata_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `
      )
      .run(
        id,
        input.sourceKind,
        input.sourceUri ?? null,
        input.sourceRef ?? null,
        input.chatId ?? null,
        input.excerpt,
        input.authorId ?? null,
        input.authorName ?? null,
        input.secLabel ?? null,
        input.ring,
        capturedAtMs,
        JSON.stringify(input.metadata ?? {})
      );

    return this.getEvidenceByIdUnchecked(id)!;
  }

  getEvidenceByIds(ids: string[], scope: AccessScope): EvidenceRecord[] {
    if (ids.length === 0) return [];
    const acl = this.buildRingClause(scope);
    if (acl.sql === "1 = 0") return [];
    const ph = ids.map(() => "?").join(", ");
    const rows = this.db
      .prepare(`SELECT * FROM cog_evidence WHERE id IN (${ph}) AND ${acl.sql}`)
      .all(...ids, ...acl.params) as Array<Record<string, unknown>>;
    return rows.map(rowToEvidence);
  }

  // -------------------- Claims (Bi-Temporal + Provenance + Taint) --------------------

  createClaim(input: CreateClaimInput): ClaimRecord {
    const evidenceIds = [...(input.evidenceIds ?? [])];
    if (input.inlineEvidence) {
      const ev = this.addEvidence(input.inlineEvidence);
      evidenceIds.push(ev.id);
    }
    if (evidenceIds.length === 0) {
      throw new Error("Claim requires at least one Evidence record (mandatory provenance invariant)");
    }

    // Fetch evidence rings to enforce Taint Tracking
    const ph = evidenceIds.map(() => "?").join(", ");
    const evRows = this.db
      .prepare(`SELECT id, ring FROM cog_evidence WHERE id IN (${ph})`)
      .all(...evidenceIds) as Array<{ id: string; ring: VisibilityRing }>;

    if (evRows.length !== new Set(evidenceIds).size) {
      throw new Error("One or more referenced evidenceIds do not exist");
    }

    const taintedFloor = computeTaintedRing(evRows.map((r) => r.ring));
    const requestedRing = input.ring ?? taintedFloor;
    if (!isValidVisibilityRing(requestedRing)) {
      throw new RingViolationError(`Invalid visibility ring: ${requestedRing}`);
    }
    if (!input.explicitOwnerPromotion && !isRingAtLeastAsStrict(requestedRing, taintedFloor)) {
      throw new RingViolationError(
        `Taint violation: cannot assign ring '${requestedRing}' looser than source evidence floor '${taintedFloor}' without explicitOwnerPromotion`
      );
    }

    const id = input.id ?? `clm_${randomUUID().slice(0, 12)}`;
    const now = Date.now();
    const status = input.status ?? "active";
    const verification = input.verification ?? "inferred";
    const tags = input.tags ?? [];

    this.db
      .prepare(
        `
        INSERT INTO cog_claims (
          id, category, subject_entity_id, object_entity_id, statement, status, verification,
          confidence, salience, ring, valid_from_ms, valid_to_ms, superseded_by,
          tags_json, metadata_json, created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?)
        `
      )
      .run(
        id,
        input.category,
        input.subjectEntityId ?? null,
        input.objectEntityId ?? null,
        input.statement.trim(),
        status,
        verification,
        clamp01(input.confidence ?? 0.75),
        clamp01(input.salience ?? 0.5),
        requestedRing,
        input.validFromMs ?? now,
        input.validToMs ?? null,
        JSON.stringify(tags),
        JSON.stringify(input.metadata ?? {}),
        now,
        now
      );

    const linkStmt = this.db.prepare(
      "INSERT OR IGNORE INTO cog_claim_evidence (claim_id, evidence_id) VALUES (?, ?)"
    );
    for (const evId of evidenceIds) {
      linkStmt.run(id, evId);
    }

    this.indexClaimFts(id, input.statement, tags);
    return this.getClaimUnchecked(id)!;
  }

  /**
   * Bi-temporal supersede: closes `oldClaimId`'s validity interval (`valid_to_ms = now`,
   * `status = 'superseded'`, `superseded_by = newId`) and creates the new active Claim.
   */
  supersedeClaim(
    oldClaimId: string,
    newClaimInput: CreateClaimInput
  ): { oldClaim: ClaimRecord; newClaim: ClaimRecord } {
    const existing = this.getClaimUnchecked(oldClaimId);
    if (!existing) {
      throw new Error(`Claim not found: ${oldClaimId}`);
    }

    const now = Date.now();
    const newClaim = this.createClaim({
      ...newClaimInput,
      subjectEntityId: newClaimInput.subjectEntityId ?? existing.subjectEntityId,
      objectEntityId: newClaimInput.objectEntityId ?? existing.objectEntityId,
      validFromMs: newClaimInput.validFromMs ?? now,
    });

    this.db
      .prepare(
        `
        UPDATE cog_claims
        SET status = 'superseded',
            valid_to_ms = COALESCE(valid_to_ms, ?),
            superseded_by = ?,
            updated_at_ms = ?
        WHERE id = ?
        `
      )
      .run(now, newClaim.id, now, oldClaimId);

    return {
      oldClaim: this.getClaimUnchecked(oldClaimId)!,
      newClaim,
    };
  }

  updateClaim(
    id: string,
    patch: {
      statement?: string;
      status?: ClaimStatus;
      verification?: VerificationLevel;
      confidence?: number;
      salience?: number;
      tags?: string[];
      validToMs?: number | null;
      metadata?: Record<string, unknown>;
    }
  ): ClaimRecord | null {
    const existing = this.getClaimUnchecked(id);
    if (!existing) return null;

    const now = Date.now();
    const statement = patch.statement !== undefined ? patch.statement.trim() : existing.statement;
    const status = patch.status ?? existing.status;
    const verification = patch.verification ?? existing.verification;
    const confidence = patch.confidence !== undefined ? clamp01(patch.confidence) : existing.confidence;
    const salience = patch.salience !== undefined ? clamp01(patch.salience) : existing.salience;
    const tags = patch.tags ?? existing.tags;
    const validToMs = patch.validToMs === null ? null : (patch.validToMs ?? existing.validToMs ?? null);
    const metadata = patch.metadata ? { ...existing.metadata, ...patch.metadata } : existing.metadata;

    this.db
      .prepare(
        `
        UPDATE cog_claims
        SET statement = ?, status = ?, verification = ?, confidence = ?, salience = ?,
            tags_json = ?, valid_to_ms = ?, metadata_json = ?, updated_at_ms = ?
        WHERE id = ?
        `
      )
      .run(
        statement,
        status,
        verification,
        confidence,
        salience,
        JSON.stringify(tags),
        validToMs,
        JSON.stringify(metadata),
        now,
        id
      );

    this.indexClaimFts(id, statement, tags);
    return this.getClaimUnchecked(id);
  }

  /**
   * Explicit Ring Promotion/Demotion with metadata audit trail.
   */
  promoteClaimRing(id: string, targetRing: VisibilityRing, actorId: string): ClaimRecord | null {
    if (!isValidVisibilityRing(targetRing)) {
      throw new RingViolationError(`Invalid target ring: ${targetRing}`);
    }
    const existing = this.getClaimUnchecked(id);
    if (!existing) return null;

    const history = Array.isArray(existing.metadata.ringHistory)
      ? (existing.metadata.ringHistory as unknown[])
      : [];
    history.push({
      from: existing.ring,
      to: targetRing,
      actorId,
      tsMs: Date.now(),
    });

    const now = Date.now();
    this.db
      .prepare(
        `UPDATE cog_claims SET ring = ?, metadata_json = ?, updated_at_ms = ? WHERE id = ?`
      )
      .run(targetRing, JSON.stringify({ ...existing.metadata, ringHistory: history }), now, id);

    // Keep embedding ring synchronized so vector search respects the updated ACL immediately
    this.db
      .prepare(`UPDATE cog_embeddings SET ring = ?, updated_at_ms = ? WHERE target_kind = 'claim' AND target_id = ?`)
      .run(targetRing, now, id);

    return this.getClaimUnchecked(id);
  }

  getClaim(id: string, scope: AccessScope): ClaimRecord | null {
    const acl = this.buildRingClause(scope);
    const row = this.db
      .prepare(`SELECT * FROM cog_claims WHERE id = ? AND ${acl.sql}`)
      .get(id, ...acl.params) as Record<string, unknown> | undefined;
    return row ? this.hydrateClaim(row) : null;
  }

  listClaims(
    filter: {
      status?: ClaimStatus | ClaimStatus[];
      category?: ClaimCategory;
      subjectEntityId?: string;
      query?: string;
      limit?: number;
      offset?: number;
    } = {},
    scope: AccessScope
  ): ClaimRecord[] {
    const acl = this.buildRingClause(scope);
    const clauses: string[] = [acl.sql];
    const params: (string | number)[] = [...acl.params];

    if (filter.status) {
      const statuses = Array.isArray(filter.status) ? filter.status : [filter.status];
      const ph = statuses.map(() => "?").join(", ");
      clauses.push(`status IN (${ph})`);
      params.push(...statuses);
    }
    if (filter.category) {
      clauses.push("category = ?");
      params.push(filter.category);
    }
    if (filter.subjectEntityId) {
      clauses.push("(subject_entity_id = ? OR object_entity_id = ?)");
      params.push(filter.subjectEntityId, filter.subjectEntityId);
    }
    if (filter.query && filter.query.trim()) {
      const like = `%${filter.query.trim()}%`;
      clauses.push("(statement LIKE ? OR tags_json LIKE ?)");
      params.push(like, like);
    }

    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const offset = Math.max(0, filter.offset ?? 0);
    const rows = this.db
      .prepare(
        `
        SELECT * FROM cog_claims
        WHERE ${clauses.join(" AND ")}
        ORDER BY updated_at_ms DESC
        LIMIT ? OFFSET ?
        `
      )
      .all(...params, limit, offset) as Array<Record<string, unknown>>;

    return rows.map((r) => this.hydrateClaim(r));
  }

  searchClaimsFts(
    query: string,
    scope: AccessScope,
    opts: { limit?: number; includeHistorical?: boolean; atTimeMs?: number } = {}
  ): Array<{ claim: ClaimRecord; fts: FtsHit }> {
    const matchExpr = buildFtsMatchQuery(query);
    if (!matchExpr) return [];
    const acl = this.buildRingClause(scope, "c.ring");
    if (acl.sql === "1 = 0") return [];

    const limit = Math.max(1, Math.min(200, opts.limit ?? 30));
    const statusClause = opts.includeHistorical
      ? "c.status IN ('active', 'contested', 'superseded')"
      : "c.status IN ('active', 'contested')";

    const timeClause =
      opts.atTimeMs !== undefined
        ? "AND c.valid_from_ms <= ? AND (c.valid_to_ms IS NULL OR c.valid_to_ms > ?)"
        : "";
    const timeParams = opts.atTimeMs !== undefined ? [opts.atTimeMs, opts.atTimeMs] : [];

    const rows = this.db
      .prepare(
        `
        SELECT c.*, bm25(cog_claims_fts) AS bm25_score
        FROM cog_claims_fts f
        INNER JOIN cog_claims c ON c.id = f.claim_id
        WHERE cog_claims_fts MATCH ?
          AND ${acl.sql}
          AND ${statusClause}
          ${timeClause}
        ORDER BY bm25_score ASC
        LIMIT ?
        `
      )
      .all(matchExpr, ...acl.params, ...timeParams, limit) as Array<Record<string, unknown>>;

    return rows.map((r, idx) => ({
      claim: this.hydrateClaim(r),
      fts: { id: String(r.id), bm25: Number(r.bm25_score ?? 0), rank: idx + 1 },
    }));
  }

  searchClaimsByEntities(
    entityIds: string[],
    scope: AccessScope,
    opts: { limit?: number; includeHistorical?: boolean; atTimeMs?: number } = {}
  ): ClaimRecord[] {
    if (entityIds.length === 0) return [];
    const acl = this.buildRingClause(scope);
    if (acl.sql === "1 = 0") return [];

    const ph = entityIds.map(() => "?").join(", ");
    const statusClause = opts.includeHistorical
      ? "status IN ('active', 'contested', 'superseded')"
      : "status IN ('active', 'contested')";
    const timeClause =
      opts.atTimeMs !== undefined
        ? "AND valid_from_ms <= ? AND (valid_to_ms IS NULL OR valid_to_ms > ?)"
        : "";
    const timeParams = opts.atTimeMs !== undefined ? [opts.atTimeMs, opts.atTimeMs] : [];
    const limit = Math.max(1, Math.min(200, opts.limit ?? 30));

    const rows = this.db
      .prepare(
        `
        SELECT * FROM cog_claims
        WHERE ${acl.sql}
          AND ${statusClause}
          ${timeClause}
          AND (subject_entity_id IN (${ph}) OR object_entity_id IN (${ph}))
        ORDER BY salience DESC, updated_at_ms DESC
        LIMIT ?
        `
      )
      .all(...acl.params, ...timeParams, ...entityIds, ...entityIds, limit) as Array<
      Record<string, unknown>
    >;

    return rows.map((r) => this.hydrateClaim(r));
  }

  private indexClaimFts(claimId: string, statement: string, tags: string[]): void {
    const tokens = tokenizeForFts(`${statement} ${tags.join(" ")}`);
    this.db.prepare("DELETE FROM cog_claims_fts WHERE claim_id = ?").run(claimId);
    if (tokens) {
      this.db
        .prepare("INSERT INTO cog_claims_fts (claim_id, tokens) VALUES (?, ?)")
        .run(claimId, tokens);
    }
  }

  // -------------------- Commitments (Todos + Tombstone Protection) --------------------

  upsertCommitment(input: CreateCommitmentInput): {
    commitment: CommitmentRecord | null;
    skippedByTombstone: boolean;
  } {
    if (!isValidVisibilityRing(input.ring)) {
      throw new RingViolationError(`Invalid visibility ring: ${input.ring}`);
    }

    const dedupeKey = input.dedupeKey?.trim() || undefined;
    if (dedupeKey && !input.forceReopen) {
      const tomb = this.db
        .prepare("SELECT dedupe_key FROM cog_commitment_tombstones WHERE dedupe_key = ?")
        .get(dedupeKey) as { dedupe_key?: string } | undefined;
      if (tomb?.dedupe_key) {
        return { commitment: null, skippedByTombstone: true };
      }
    }

    const now = Date.now();
    let id = input.id;
    if (!id && dedupeKey) {
      const existing = this.db
        .prepare("SELECT id FROM cog_commitments WHERE dedupe_key = ? LIMIT 1")
        .get(dedupeKey) as { id?: string } | undefined;
      if (existing?.id) id = existing.id;
    }
    id = id ?? `todo_${randomUUID().slice(0, 12)}`;

    if (dedupeKey && input.forceReopen) {
      this.db
        .prepare("DELETE FROM cog_commitment_tombstones WHERE dedupe_key = ?")
        .run(dedupeKey);
    }

    const status = input.status ?? "open";
    const closedAtMs = status === "done" || status === "cancelled" ? now : null;

    this.db
      .prepare(
        `
        INSERT INTO cog_commitments (
          id, title, detail, status, priority, assignee_entity_id, requester_entity_id,
          project_entity_id, chat_id, due_at_ms, dedupe_key, ring, verification,
          evidence_ids_json, metadata_json, created_at_ms, updated_at_ms, closed_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          title = excluded.title,
          detail = CASE WHEN excluded.detail != '' THEN excluded.detail ELSE cog_commitments.detail END,
          status = excluded.status,
          priority = excluded.priority,
          assignee_entity_id = COALESCE(excluded.assignee_entity_id, cog_commitments.assignee_entity_id),
          requester_entity_id = COALESCE(excluded.requester_entity_id, cog_commitments.requester_entity_id),
          project_entity_id = COALESCE(excluded.project_entity_id, cog_commitments.project_entity_id),
          due_at_ms = COALESCE(excluded.due_at_ms, cog_commitments.due_at_ms),
          ring = excluded.ring,
          verification = excluded.verification,
          evidence_ids_json = excluded.evidence_ids_json,
          metadata_json = excluded.metadata_json,
          updated_at_ms = excluded.updated_at_ms,
          closed_at_ms = excluded.closed_at_ms
        `
      )
      .run(
        id,
        input.title.trim(),
        input.detail ?? "",
        status,
        input.priority ?? "p2",
        input.assigneeEntityId ?? null,
        input.requesterEntityId ?? null,
        input.projectEntityId ?? null,
        input.chatId ?? null,
        input.dueAtMs ?? null,
        dedupeKey ?? null,
        input.ring,
        input.verification ?? "inferred",
        JSON.stringify(input.evidenceIds ?? []),
        JSON.stringify(input.metadata ?? {}),
        now,
        now,
        closedAtMs
      );

    if ((status === "done" || status === "cancelled") && dedupeKey) {
      this.writeTombstone(dedupeKey, id, status, "created_closed");
    }

    return { commitment: this.getCommitmentUnchecked(id), skippedByTombstone: false };
  }

  transitionCommitment(
    id: string,
    newStatus: CommitmentStatus,
    opts: { reason?: string; priority?: CommitmentPriority; dueAtMs?: number | null } = {}
  ): CommitmentRecord | null {
    const existing = this.getCommitmentUnchecked(id);
    if (!existing) return null;

    const now = Date.now();
    const isTerminal = newStatus === "done" || newStatus === "cancelled";
    const closedAtMs = isTerminal ? now : null;
    const priority = opts.priority ?? existing.priority;
    const dueAtMs = opts.dueAtMs === null ? null : (opts.dueAtMs ?? existing.dueAtMs ?? null);

    this.db
      .prepare(
        `
        UPDATE cog_commitments
        SET status = ?, priority = ?, due_at_ms = ?, updated_at_ms = ?, closed_at_ms = ?
        WHERE id = ?
        `
      )
      .run(newStatus, priority, dueAtMs, now, closedAtMs, id);

    if (isTerminal) {
      const key = existing.dedupeKey ?? existing.id;
      this.writeTombstone(key, id, newStatus, opts.reason);
    } else if (existing.dedupeKey) {
      this.db
        .prepare("DELETE FROM cog_commitment_tombstones WHERE dedupe_key = ?")
        .run(existing.dedupeKey);
    }

    return this.getCommitmentUnchecked(id);
  }

  listCommitments(
    filter: {
      status?: CommitmentStatus | CommitmentStatus[];
      chatId?: string;
      projectEntityId?: string;
      assigneeEntityId?: string;
      limit?: number;
    } = {},
    scope: AccessScope
  ): CommitmentRecord[] {
    const acl = this.buildRingClause(scope);
    const clauses: string[] = [acl.sql];
    const params: (string | number)[] = [...acl.params];

    if (filter.status) {
      const statuses = Array.isArray(filter.status) ? filter.status : [filter.status];
      const ph = statuses.map(() => "?").join(", ");
      clauses.push(`status IN (${ph})`);
      params.push(...statuses);
    }
    if (filter.chatId) {
      clauses.push("chat_id = ?");
      params.push(filter.chatId);
    }
    if (filter.projectEntityId) {
      clauses.push("project_entity_id = ?");
      params.push(filter.projectEntityId);
    }
    if (filter.assigneeEntityId) {
      clauses.push("assignee_entity_id = ?");
      params.push(filter.assigneeEntityId);
    }

    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const rows = this.db
      .prepare(
        `
        SELECT * FROM cog_commitments
        WHERE ${clauses.join(" AND ")}
        ORDER BY
          CASE priority WHEN 'p0' THEN 0 WHEN 'p1' THEN 1 WHEN 'p2' THEN 2 ELSE 3 END ASC,
          CASE WHEN due_at_ms IS NULL THEN 1 ELSE 0 END ASC,
          due_at_ms ASC,
          updated_at_ms DESC
        LIMIT ?
        `
      )
      .all(...params, limit) as Array<Record<string, unknown>>;

    return rows.map(rowToCommitment);
  }

  private writeTombstone(
    dedupeKey: string,
    commitmentId: string,
    finalStatus: string,
    reason?: string
  ): void {
    this.db
      .prepare(
        `
        INSERT INTO cog_commitment_tombstones (dedupe_key, commitment_id, final_status, reason, closed_at_ms)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(dedupe_key) DO UPDATE SET
          commitment_id = excluded.commitment_id,
          final_status = excluded.final_status,
          reason = excluded.reason,
          closed_at_ms = excluded.closed_at_ms
        `
      )
      .run(dedupeKey, commitmentId, finalStatus, reason ?? null, Date.now());
  }

  // -------------------- Playbooks (Procedural Memory) --------------------

  upsertPlaybook(input: {
    id?: string;
    title: string;
    scope?: string;
    triggerConditions?: string[];
    instructions: string;
    beforeAfterExamples?: PlaybookExample[];
    ring?: VisibilityRing;
    verification?: VerificationLevel;
    status?: PlaybookStatus;
    evidenceIds?: string[];
    metadata?: Record<string, unknown>;
  }): PlaybookRecord {
    const ring = input.ring ?? "owner_private";
    if (!isValidVisibilityRing(ring)) {
      throw new RingViolationError(`Invalid visibility ring: ${ring}`);
    }
    const id = input.id ?? `pb_${randomUUID().slice(0, 12)}`;
    const now = Date.now();

    this.db
      .prepare(
        `
        INSERT INTO cog_playbooks (
          id, title, scope, trigger_conditions_json, instructions, examples_json,
          ring, verification, status, evidence_ids_json, metadata_json, created_at_ms, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          title = excluded.title,
          scope = excluded.scope,
          trigger_conditions_json = excluded.trigger_conditions_json,
          instructions = excluded.instructions,
          examples_json = excluded.examples_json,
          ring = excluded.ring,
          verification = excluded.verification,
          status = excluded.status,
          evidence_ids_json = excluded.evidence_ids_json,
          metadata_json = excluded.metadata_json,
          updated_at_ms = excluded.updated_at_ms
        `
      )
      .run(
        id,
        input.title.trim(),
        input.scope ?? "global",
        JSON.stringify(input.triggerConditions ?? []),
        input.instructions.trim(),
        JSON.stringify(input.beforeAfterExamples ?? []),
        ring,
        input.verification ?? "inferred",
        input.status ?? "active",
        JSON.stringify(input.evidenceIds ?? []),
        JSON.stringify(input.metadata ?? {}),
        now,
        now
      );

    return this.getPlaybookUnchecked(id)!;
  }

  updatePlaybook(
    id: string,
    patch: Partial<{
      title: string;
      scope: string;
      triggerConditions: string[];
      instructions: string;
      beforeAfterExamples: PlaybookExample[];
      ring: VisibilityRing;
      verification: VerificationLevel;
      status: PlaybookStatus;
    }>
  ): PlaybookRecord | null {
    const existing = this.getPlaybookUnchecked(id);
    if (!existing) return null;
    if (patch.ring && !isValidVisibilityRing(patch.ring)) {
      throw new RingViolationError(`Invalid visibility ring: ${patch.ring}`);
    }
    return this.upsertPlaybook({
      id,
      title: patch.title ?? existing.title,
      scope: patch.scope ?? existing.scope,
      triggerConditions: patch.triggerConditions ?? existing.triggerConditions,
      instructions: patch.instructions ?? existing.instructions,
      beforeAfterExamples: patch.beforeAfterExamples ?? existing.beforeAfterExamples,
      ring: patch.ring ?? existing.ring,
      verification: patch.verification ?? existing.verification,
      status: patch.status ?? existing.status,
      evidenceIds: existing.evidenceIds,
      metadata: existing.metadata,
    });
  }

  listPlaybooks(
    filter: { status?: PlaybookStatus; scopeKey?: string; limit?: number } = {},
    scope: AccessScope
  ): PlaybookRecord[] {
    const acl = this.buildRingClause(scope);
    const clauses: string[] = [acl.sql];
    const params: (string | number)[] = [...acl.params];

    if (filter.status) {
      clauses.push("status = ?");
      params.push(filter.status);
    }
    if (filter.scopeKey) {
      clauses.push("(scope = 'global' OR scope = ?)");
      params.push(filter.scopeKey);
    }

    const limit = Math.max(1, Math.min(200, filter.limit ?? 50));
    const rows = this.db
      .prepare(
        `
        SELECT * FROM cog_playbooks
        WHERE ${clauses.join(" AND ")}
        ORDER BY
          CASE verification WHEN 'owner_verified' THEN 0 ELSE 1 END ASC,
          hit_count DESC,
          updated_at_ms DESC
        LIMIT ?
        `
      )
      .all(...params, limit) as Array<Record<string, unknown>>;

    return rows.map(rowToPlaybook);
  }

  recordPlaybookHit(id: string): void {
    this.db
      .prepare(
        `UPDATE cog_playbooks SET hit_count = hit_count + 1, last_hit_at_ms = ? WHERE id = ?`
      )
      .run(Date.now(), id);
  }

  recordPlaybookOverride(id: string): void {
    this.db
      .prepare(
        `UPDATE cog_playbooks SET owner_override_count = owner_override_count + 1, updated_at_ms = ? WHERE id = ?`
      )
      .run(Date.now(), id);
  }

  // -------------------- Wiki Pages & Sections --------------------

  upsertWikiPageAndSections(
    page: Omit<WikiPageRecord, "updatedAtMs"> & { updatedAtMs?: number },
    sections: Array<Omit<WikiSectionRecord, "updatedAtMs"> & { updatedAtMs?: number }>
  ): void {
    if (!isValidVisibilityRing(page.ring)) {
      throw new RingViolationError(`Invalid wiki page ring: ${page.ring}`);
    }
    const now = page.updatedAtMs ?? Date.now();
    this.db
      .prepare(
        `
        INSERT INTO cog_wiki_pages (
          slug, title, category, entity_id, ring, human_locked, summary, file_path, content_hash, updated_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(slug) DO UPDATE SET
          title = excluded.title,
          category = excluded.category,
          entity_id = excluded.entity_id,
          ring = excluded.ring,
          human_locked = excluded.human_locked,
          summary = excluded.summary,
          file_path = excluded.file_path,
          content_hash = excluded.content_hash,
          updated_at_ms = excluded.updated_at_ms
        `
      )
      .run(
        page.slug,
        page.title,
        page.category,
        page.entityId ?? null,
        page.ring,
        page.humanLocked ? 1 : 0,
        page.summary,
        page.filePath ?? null,
        page.contentHash,
        now
      );

    // Replace sections and FTS entries atomically for this page
    this.db.prepare("DELETE FROM cog_wiki_fts WHERE page_slug = ?").run(page.slug);
    this.db.prepare("DELETE FROM cog_wiki_sections WHERE page_slug = ?").run(page.slug);

    const insertSec = this.db.prepare(
      `
      INSERT INTO cog_wiki_sections (
        id, page_slug, heading, level, section_order, content, ring, human_locked, token_estimate, updated_at_ms
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `
    );
    const insertFts = this.db.prepare(
      "INSERT INTO cog_wiki_fts (section_id, page_slug, tokens) VALUES (?, ?, ?)"
    );

    for (const sec of sections) {
      // Section ring is at least as strict as page ring
      const effectiveRing = computeTaintedRing([page.ring, sec.ring]);
      insertSec.run(
        sec.id,
        page.slug,
        sec.heading,
        sec.level,
        sec.sectionOrder,
        sec.content,
        effectiveRing,
        sec.humanLocked ? 1 : 0,
        sec.tokenEstimate,
        sec.updatedAtMs ?? now
      );
      const tokens = tokenizeForFts(`${page.title} ${sec.heading} ${sec.content}`);
      if (tokens) {
        insertFts.run(sec.id, page.slug, tokens);
      }
    }
  }

  listWikiPages(scope: AccessScope, limit = 100): WikiPageRecord[] {
    const acl = this.buildRingClause(scope);
    const rows = this.db
      .prepare(`SELECT * FROM cog_wiki_pages WHERE ${acl.sql} ORDER BY updated_at_ms DESC LIMIT ?`)
      .all(...acl.params, Math.max(1, Math.min(500, limit))) as Array<Record<string, unknown>>;
    return rows.map(rowToWikiPage);
  }

  getWikiPage(slug: string, scope: AccessScope): {
    page: WikiPageRecord | null;
    sections: WikiSectionRecord[];
  } {
    const acl = this.buildRingClause(scope);
    const pageRow = this.db
      .prepare(`SELECT * FROM cog_wiki_pages WHERE slug = ? AND ${acl.sql}`)
      .get(slug, ...acl.params) as Record<string, unknown> | undefined;
    if (!pageRow) return { page: null, sections: [] };

    const secRows = this.db
      .prepare(
        `SELECT * FROM cog_wiki_sections WHERE page_slug = ? AND ${acl.sql} ORDER BY section_order ASC`
      )
      .all(slug, ...acl.params) as Array<Record<string, unknown>>;

    return {
      page: rowToWikiPage(pageRow),
      sections: secRows.map(rowToWikiSection),
    };
  }

  searchWikiSectionsFts(
    query: string,
    scope: AccessScope,
    limit = 20
  ): Array<{ section: WikiSectionRecord; fts: FtsHit }> {
    const matchExpr = buildFtsMatchQuery(query);
    if (!matchExpr) return [];
    const acl = this.buildRingClause(scope, "s.ring");
    if (acl.sql === "1 = 0") return [];

    const rows = this.db
      .prepare(
        `
        SELECT s.*, bm25(cog_wiki_fts) AS bm25_score
        FROM cog_wiki_fts f
        INNER JOIN cog_wiki_sections s ON s.id = f.section_id
        WHERE cog_wiki_fts MATCH ? AND ${acl.sql}
        ORDER BY bm25_score ASC
        LIMIT ?
        `
      )
      .all(matchExpr, ...acl.params, Math.max(1, Math.min(100, limit))) as Array<
      Record<string, unknown>
    >;

    return rows.map((r, idx) => ({
      section: rowToWikiSection(r),
      fts: { id: String(r.id), bm25: Number(r.bm25_score ?? 0), rank: idx + 1 },
    }));
  }

  // -------------------- Vector Embeddings (Zero-Native-Dep Cosine Store) --------------------

  upsertEmbedding(input: {
    targetKind: EmbeddingTargetKind;
    targetId: string;
    model: string;
    ring: VisibilityRing;
    vector: number[];
  }): void {
    if (!isValidVisibilityRing(input.ring)) {
      throw new RingViolationError(`Invalid embedding ring: ${input.ring}`);
    }
    if (input.vector.length === 0) return;
    const f32 = new Float32Array(input.vector);
    const bytes = new Uint8Array(f32.buffer, f32.byteOffset, f32.byteLength);
    this.db
      .prepare(
        `
        INSERT INTO cog_embeddings (target_kind, target_id, model, dimensions, ring, vector_blob, updated_at_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(target_kind, target_id, model) DO UPDATE SET
          dimensions = excluded.dimensions,
          ring = excluded.ring,
          vector_blob = excluded.vector_blob,
          updated_at_ms = excluded.updated_at_ms
        `
      )
      .run(
        input.targetKind,
        input.targetId,
        input.model,
        input.vector.length,
        input.ring,
        bytes,
        Date.now()
      );
  }

  searchEmbeddingsCosine(
    targetKind: EmbeddingTargetKind,
    queryVector: number[],
    scope: AccessScope,
    opts: { model?: string; limit?: number; minScore?: number } = {}
  ): EmbeddingSearchHit[] {
    if (queryVector.length === 0) return [];
    const acl = this.buildRingClause(scope);
    if (acl.sql === "1 = 0") return [];

    const clauses = ["target_kind = ?", "dimensions = ?", acl.sql];
    const params: (string | number)[] = [targetKind, queryVector.length, ...acl.params];
    if (opts.model) {
      clauses.push("model = ?");
      params.push(opts.model);
    }

    const rows = this.db
      .prepare(`SELECT target_id, vector_blob FROM cog_embeddings WHERE ${clauses.join(" AND ")}`)
      .all(...params) as Array<{ target_id: string; vector_blob: Uint8Array }>;

    const qNorm = vectorNorm(queryVector);
    if (qNorm === 0) return [];

    const minScore = opts.minScore ?? 0.0;
    const hits: EmbeddingSearchHit[] = [];

    for (const r of rows) {
      const blob = r.vector_blob;
      if (!blob || blob.byteLength !== queryVector.length * 4) continue;
      const aligned = blob.buffer.slice(blob.byteOffset, blob.byteOffset + blob.byteLength);
      const vec = new Float32Array(aligned);
      let dot = 0;
      let vNormSq = 0;
      for (let i = 0; i < vec.length; i++) {
        const vi = vec[i]!;
        dot += queryVector[i]! * vi;
        vNormSq += vi * vi;
      }
      const denom = qNorm * Math.sqrt(vNormSq);
      const score = denom > 0 ? dot / denom : 0;
      if (score >= minScore) {
        hits.push({ targetId: r.target_id, score });
      }
    }

    hits.sort((a, b) => b.score - a.score);
    return hits.slice(0, Math.max(1, Math.min(200, opts.limit ?? 30)));
  }

  // -------------------- Entity Dossier & Stats --------------------

  getEntityDossier(entityId: string, scope: AccessScope): {
    entity: EntityRecord | null;
    aliases: EntityAliasRecord[];
    claims: ClaimRecord[];
    commitments: CommitmentRecord[];
    neighbors: GraphNeighborHit[];
  } {
    const entity = this.getEntity(entityId, scope);
    if (!entity) {
      return { entity: null, aliases: [], claims: [], commitments: [], neighbors: [] };
    }
    const aliases = this.listEntityAliases(entityId);
    const claims = this.listClaims({ subjectEntityId: entityId, limit: 50 }, scope);
    const commitments = this.listCommitments({ projectEntityId: entityId, limit: 30 }, scope);
    const neighbors = this.getGraphNeighbors([entityId], scope, 1);
    return { entity, aliases, claims, commitments, neighbors };
  }

  getStats(): CognitiveStats {
    const countOf = (table: string): number => {
      const row = this.db.prepare(`SELECT COUNT(*) AS cnt FROM ${table}`).get() as { cnt: number };
      return Number(row?.cnt ?? 0);
    };
    const groupCount = (table: string, col: string): Record<string, number> => {
      const rows = this.db
        .prepare(`SELECT ${col} AS k, COUNT(*) AS cnt FROM ${table} GROUP BY ${col}`)
        .all() as Array<{ k: string; cnt: number }>;
      const out: Record<string, number> = {};
      for (const r of rows) out[String(r.k)] = Number(r.cnt ?? 0);
      return out;
    };

    return {
      entities: countOf("cog_entities"),
      aliases: countOf("cog_entity_aliases"),
      relations: countOf("cog_relations"),
      evidence: countOf("cog_evidence"),
      claimsByStatus: groupCount("cog_claims", "status"),
      commitmentsByStatus: groupCount("cog_commitments", "status"),
      playbooksByStatus: groupCount("cog_playbooks", "status"),
      wikiPages: countOf("cog_wiki_pages"),
      wikiSections: countOf("cog_wiki_sections"),
      embeddings: countOf("cog_embeddings"),
      tombstones: countOf("cog_commitment_tombstones"),
    };
  }

  // -------------------- Internal Unchecked Helpers --------------------

  private getEntityUnchecked(id: string): EntityRecord | null {
    const row = this.db
      .prepare("SELECT * FROM cog_entities WHERE id = ?")
      .get(id) as Record<string, unknown> | undefined;
    return row ? rowToEntity(row) : null;
  }

  private getEvidenceByIdUnchecked(id: string): EvidenceRecord | null {
    const row = this.db
      .prepare("SELECT * FROM cog_evidence WHERE id = ?")
      .get(id) as Record<string, unknown> | undefined;
    return row ? rowToEvidence(row) : null;
  }

  private getClaimUnchecked(id: string): ClaimRecord | null {
    const row = this.db
      .prepare("SELECT * FROM cog_claims WHERE id = ?")
      .get(id) as Record<string, unknown> | undefined;
    return row ? this.hydrateClaim(row) : null;
  }

  private getCommitmentUnchecked(id: string): CommitmentRecord | null {
    const row = this.db
      .prepare("SELECT * FROM cog_commitments WHERE id = ?")
      .get(id) as Record<string, unknown> | undefined;
    return row ? rowToCommitment(row) : null;
  }

  private getPlaybookUnchecked(id: string): PlaybookRecord | null {
    const row = this.db
      .prepare("SELECT * FROM cog_playbooks WHERE id = ?")
      .get(id) as Record<string, unknown> | undefined;
    return row ? rowToPlaybook(row) : null;
  }

  private hydrateClaim(r: Record<string, unknown>): ClaimRecord {
    const id = String(r.id ?? "");
    const evRows = this.db
      .prepare("SELECT evidence_id FROM cog_claim_evidence WHERE claim_id = ?")
      .all(id) as Array<{ evidence_id: string }>;
    return {
      id,
      category: String(r.category ?? "fact") as ClaimCategory,
      subjectEntityId: r.subject_entity_id ? String(r.subject_entity_id) : undefined,
      objectEntityId: r.object_entity_id ? String(r.object_entity_id) : undefined,
      statement: String(r.statement ?? ""),
      status: String(r.status ?? "active") as ClaimStatus,
      verification: String(r.verification ?? "inferred") as VerificationLevel,
      confidence: Number(r.confidence ?? 0.7),
      salience: Number(r.salience ?? 0.5),
      ring: String(r.ring ?? "owner_private") as VisibilityRing,
      validFromMs: Number(r.valid_from_ms ?? 0),
      validToMs: r.valid_to_ms !== null && r.valid_to_ms !== undefined ? Number(r.valid_to_ms) : undefined,
      supersededBy: r.superseded_by ? String(r.superseded_by) : undefined,
      tags: safeJsonArray<string>(r.tags_json),
      evidenceIds: evRows.map((x) => x.evidence_id),
      metadata: safeJsonObj(r.metadata_json),
      createdAtMs: Number(r.created_at_ms ?? 0),
      updatedAtMs: Number(r.updated_at_ms ?? 0),
    };
  }
}

// -------------------- Row Mappers & Utilities --------------------

function clamp01(v: number): number {
  if (!Number.isFinite(v)) return 0.5;
  return Math.max(0, Math.min(1, v));
}

function vectorNorm(v: number[]): number {
  let sum = 0;
  for (let i = 0; i < v.length; i++) sum += v[i]! * v[i]!;
  return Math.sqrt(sum);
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

function safeJsonArray<T>(raw: unknown): T[] {
  if (typeof raw !== "string" || !raw) return [];
  try {
    const p = JSON.parse(raw);
    return Array.isArray(p) ? (p as T[]) : [];
  } catch {
    return [];
  }
}

function rowToEntity(r: Record<string, unknown>): EntityRecord {
  return {
    id: String(r.id ?? ""),
    kind: String(r.kind ?? "concept") as EntityKind,
    canonicalName: String(r.canonical_name ?? ""),
    externalId: r.external_id ? String(r.external_id) : undefined,
    summary: String(r.summary ?? ""),
    ring: String(r.ring ?? "team_shared") as VisibilityRing,
    metadata: safeJsonObj(r.metadata_json),
    createdAtMs: Number(r.created_at_ms ?? 0),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
  };
}

function rowToAlias(r: Record<string, unknown>): EntityAliasRecord {
  return {
    id: Number(r.id ?? 0),
    entityId: String(r.entity_id ?? ""),
    alias: String(r.alias ?? ""),
    normalizedAlias: String(r.normalized_alias ?? ""),
    source: r.source ? String(r.source) : undefined,
    createdAtMs: Number(r.created_at_ms ?? 0),
  };
}

function rowToRelation(r: Record<string, unknown>): RelationRecord {
  return {
    id: String(r.id ?? ""),
    srcEntityId: String(r.src_entity_id ?? ""),
    relationType: String(r.relation_type ?? ""),
    dstEntityId: String(r.dst_entity_id ?? ""),
    weight: Number(r.weight ?? 1),
    ring: String(r.ring ?? "team_shared") as VisibilityRing,
    validFromMs: Number(r.valid_from_ms ?? 0),
    validToMs: r.valid_to_ms !== null && r.valid_to_ms !== undefined ? Number(r.valid_to_ms) : undefined,
    evidenceId: r.evidence_id ? String(r.evidence_id) : undefined,
    metadata: safeJsonObj(r.metadata_json),
    createdAtMs: Number(r.created_at_ms ?? 0),
  };
}

function rowToEvidence(r: Record<string, unknown>): EvidenceRecord {
  return {
    id: String(r.id ?? ""),
    sourceKind: String(r.source_kind ?? "manual") as EvidenceSourceKind,
    sourceUri: r.source_uri ? String(r.source_uri) : undefined,
    sourceRef: r.source_ref ? String(r.source_ref) : undefined,
    chatId: r.chat_id ? String(r.chat_id) : undefined,
    excerpt: String(r.excerpt ?? ""),
    authorId: r.author_id ? String(r.author_id) : undefined,
    authorName: r.author_name ? String(r.author_name) : undefined,
    secLabel: r.sec_label ? String(r.sec_label) : undefined,
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    capturedAtMs: Number(r.captured_at_ms ?? 0),
    metadata: safeJsonObj(r.metadata_json),
  };
}

function rowToCommitment(r: Record<string, unknown>): CommitmentRecord {
  return {
    id: String(r.id ?? ""),
    title: String(r.title ?? ""),
    detail: String(r.detail ?? ""),
    status: String(r.status ?? "open") as CommitmentStatus,
    priority: String(r.priority ?? "p2") as CommitmentPriority,
    assigneeEntityId: r.assignee_entity_id ? String(r.assignee_entity_id) : undefined,
    requesterEntityId: r.requester_entity_id ? String(r.requester_entity_id) : undefined,
    projectEntityId: r.project_entity_id ? String(r.project_entity_id) : undefined,
    chatId: r.chat_id ? String(r.chat_id) : undefined,
    dueAtMs: r.due_at_ms !== null && r.due_at_ms !== undefined ? Number(r.due_at_ms) : undefined,
    dedupeKey: r.dedupe_key ? String(r.dedupe_key) : undefined,
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    verification: String(r.verification ?? "inferred") as VerificationLevel,
    evidenceIds: safeJsonArray<string>(r.evidence_ids_json),
    metadata: safeJsonObj(r.metadata_json),
    createdAtMs: Number(r.created_at_ms ?? 0),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
    closedAtMs: r.closed_at_ms !== null && r.closed_at_ms !== undefined ? Number(r.closed_at_ms) : undefined,
  };
}

function rowToPlaybook(r: Record<string, unknown>): PlaybookRecord {
  return {
    id: String(r.id ?? ""),
    title: String(r.title ?? ""),
    scope: String(r.scope ?? "global"),
    triggerConditions: safeJsonArray<string>(r.trigger_conditions_json),
    instructions: String(r.instructions ?? ""),
    beforeAfterExamples: safeJsonArray<PlaybookExample>(r.examples_json),
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    verification: String(r.verification ?? "inferred") as VerificationLevel,
    status: String(r.status ?? "active") as PlaybookStatus,
    hitCount: Number(r.hit_count ?? 0),
    ownerOverrideCount: Number(r.owner_override_count ?? 0),
    lastHitAtMs: r.last_hit_at_ms !== null && r.last_hit_at_ms !== undefined ? Number(r.last_hit_at_ms) : undefined,
    evidenceIds: safeJsonArray<string>(r.evidence_ids_json),
    metadata: safeJsonObj(r.metadata_json),
    createdAtMs: Number(r.created_at_ms ?? 0),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
  };
}

function rowToWikiPage(r: Record<string, unknown>): WikiPageRecord {
  return {
    slug: String(r.slug ?? ""),
    title: String(r.title ?? ""),
    category: String(r.category ?? "topics"),
    entityId: r.entity_id ? String(r.entity_id) : undefined,
    ring: String(r.ring ?? "team_shared") as VisibilityRing,
    humanLocked: Number(r.human_locked ?? 0) === 1,
    summary: String(r.summary ?? ""),
    filePath: r.file_path ? String(r.file_path) : undefined,
    contentHash: String(r.content_hash ?? ""),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
  };
}

function rowToWikiSection(r: Record<string, unknown>): WikiSectionRecord {
  return {
    id: String(r.id ?? ""),
    pageSlug: String(r.page_slug ?? ""),
    heading: String(r.heading ?? ""),
    level: Number(r.level ?? 2),
    sectionOrder: Number(r.section_order ?? 0),
    content: String(r.content ?? ""),
    ring: String(r.ring ?? "team_shared") as VisibilityRing,
    humanLocked: Number(r.human_locked ?? 0) === 1,
    tokenEstimate: Number(r.token_estimate ?? 0),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
  };
}
