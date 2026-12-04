/**
 * Cognitive Memory & Knowledge Substrate — Core Types & 4-Ring Hard Security Primitives.
 *
 * 100% scenario-agnostic: no IM-vendor or internal-domain coupling.
 */

// -------------------- 4-Ring Visibility & Taint Tracking --------------------

export type VisibilityRing =
  | "owner_private"
  | `chat_local:${string}`
  | "team_shared"
  | "external_safe";

export type AudienceMode = "owner_dm" | "internal_group" | "internal_dm" | "external";

export interface AccessScope {
  /** Allowed visibility rings enforced at the SQL WHERE layer (empty => fail-closed). */
  allowedRings: VisibilityRing[];
  /** Current chat/conversation ID if applicable. */
  chatId?: string;
  /** Whether the caller is the Owner inside a private Owner-only context. */
  isOwnerPrivateContext?: boolean;
  /** Optional caller identity for audit records. */
  actorId?: string;
}

export function isValidVisibilityRing(ring: string): ring is VisibilityRing {
  if (ring === "owner_private" || ring === "team_shared" || ring === "external_safe") {
    return true;
  }
  return ring.startsWith("chat_local:") && ring.length > "chat_local:".length;
}

/**
 * Numeric strictness rank (lower = stricter / more confidential):
 * 0 = owner_private, 1 = chat_local:*, 2 = team_shared, 3 = external_safe
 */
export function ringStrictnessRank(ring: VisibilityRing): number {
  if (ring === "owner_private") return 0;
  if (ring.startsWith("chat_local:")) return 1;
  if (ring === "team_shared") return 2;
  return 3;
}

/**
 * Builds a strict, fail-closed `AccessScope` for a given audience context.
 *
 * Security invariants:
 * - `owner_dm`: owner_private + team_shared + external_safe (+ chat_local:<chatId> if provided)
 * - `internal_group` / `internal_dm`: NEVER owner_private, NEVER another chat's chat_local:*
 * - `external`: ONLY external_safe (and optional chat_local:<chatId> ONLY when explicitly requested)
 */
export function buildAccessScope(opts: {
  audience: AudienceMode;
  chatId?: string;
  actorId?: string;
  includeCurrentChatForExternal?: boolean;
}): AccessScope {
  const chatRing: VisibilityRing | undefined =
    opts.chatId && opts.chatId.trim() ? `chat_local:${opts.chatId.trim()}` : undefined;

  if (opts.audience === "owner_dm") {
    const allowedRings: VisibilityRing[] = ["owner_private", "team_shared", "external_safe"];
    if (chatRing) allowedRings.push(chatRing);
    return {
      allowedRings,
      chatId: opts.chatId,
      isOwnerPrivateContext: true,
      actorId: opts.actorId,
    };
  }

  if (opts.audience === "internal_group" || opts.audience === "internal_dm") {
    const allowedRings: VisibilityRing[] = ["team_shared", "external_safe"];
    if (chatRing) allowedRings.push(chatRing);
    return {
      allowedRings,
      chatId: opts.chatId,
      isOwnerPrivateContext: false,
      actorId: opts.actorId,
    };
  }

  // External (strictest outbound ring)
  const allowedRings: VisibilityRing[] = ["external_safe"];
  if (opts.includeCurrentChatForExternal && chatRing) {
    allowedRings.push(chatRing);
  }
  return {
    allowedRings,
    chatId: opts.chatId,
    isOwnerPrivateContext: false,
    actorId: opts.actorId,
  };
}

/**
 * Taint propagation invariant:
 * Given one or more source visibility rings, computes the strictest (minimum-exposure)
 * visibility ring that any derived claim, summary, or wiki section MUST inherit.
 *
 * Special cross-chat safety rule:
 * Mixing two DIFFERENT `chat_local:<A>` and `chat_local:<B>` sources escalates to
 * `owner_private` so chat A's local facts can never leak into chat B without explicit promotion.
 */
export function computeTaintedRing(sourceRings: VisibilityRing[]): VisibilityRing {
  if (sourceRings.length === 0) return "owner_private";

  let hasOwnerPrivate = false;
  let hasTeamShared = false;
  const chatLocalSet = new Set<string>();

  for (const r of sourceRings) {
    if (r === "owner_private") {
      hasOwnerPrivate = true;
    } else if (r.startsWith("chat_local:")) {
      chatLocalSet.add(r);
    } else if (r === "team_shared") {
      hasTeamShared = true;
    }
  }

  if (hasOwnerPrivate) return "owner_private";
  if (chatLocalSet.size > 1) return "owner_private";
  if (chatLocalSet.size === 1) return [...chatLocalSet][0] as VisibilityRing;
  if (hasTeamShared) return "team_shared";
  return "external_safe";
}

/**
 * Checks whether `candidateRing` is at least as strict as `requiredFloorRing`.
 * Note: two distinct `chat_local:*` rings are incomparable and therefore NOT compatible.
 */
export function isRingAtLeastAsStrict(
  candidateRing: VisibilityRing,
  requiredFloorRing: VisibilityRing
): boolean {
  if (candidateRing === requiredFloorRing) return true;
  if (candidateRing === "owner_private") return true;
  if (requiredFloorRing === "owner_private") return false;
  if (requiredFloorRing.startsWith("chat_local:")) {
    // Only identical chat_local or owner_private is at least as strict
    return false;
  }
  return ringStrictnessRank(candidateRing) <= ringStrictnessRank(requiredFloorRing);
}

/**
 * Maps generic document/message confidentiality labels to Visibility Rings (fail-closed).
 */
export function mapSecLabelToRing(secLabel?: string, fallbackChatId?: string): VisibilityRing {
  const norm = (secLabel ?? "").trim().toLowerCase();
  if (!norm) {
    return fallbackChatId ? `chat_local:${fallbackChatId}` : "owner_private";
  }
  if (
    norm === "l4" ||
    norm === "l3" ||
    norm.includes("secret") ||
    norm.includes("restricted") ||
    norm.includes("confidential") ||
    norm.includes("private")
  ) {
    return "owner_private";
  }
  if (norm === "l2" || norm.includes("internal") || norm.includes("team")) {
    return "team_shared";
  }
  if (norm === "l1" || norm.includes("public") || norm.includes("external")) {
    return "external_safe";
  }
  return fallbackChatId ? `chat_local:${fallbackChatId}` : "owner_private";
}

// -------------------- 7-Entity Personal Ontology --------------------

export type EntityKind =
  | "person"
  | "chat"
  | "project"
  | "document"
  | "system"
  | "concept"
  | "org";

export interface EntityRecord {
  id: string;
  kind: EntityKind;
  canonicalName: string;
  externalId?: string;
  summary: string;
  ring: VisibilityRing;
  metadata: Record<string, unknown>;
  createdAtMs: number;
  updatedAtMs: number;
}

export interface EntityAliasRecord {
  id: number;
  entityId: string;
  alias: string;
  normalizedAlias: string;
  source?: string;
  createdAtMs: number;
}

export interface RelationRecord {
  id: string;
  srcEntityId: string;
  relationType: string;
  dstEntityId: string;
  weight: number;
  ring: VisibilityRing;
  validFromMs: number;
  validToMs?: number;
  evidenceId?: string;
  metadata: Record<string, unknown>;
  createdAtMs: number;
}

// -------------------- Evidence, Claims, Commitments, Playbooks --------------------

export type EvidenceSourceKind =
  | "chat"
  | "doc"
  | "minute"
  | "task"
  | "manual"
  | "web"
  | "system";

export interface EvidenceRecord {
  id: string;
  sourceKind: EvidenceSourceKind;
  sourceUri?: string;
  sourceRef?: string;
  chatId?: string;
  excerpt: string;
  authorId?: string;
  authorName?: string;
  secLabel?: string;
  ring: VisibilityRing;
  capturedAtMs: number;
  metadata: Record<string, unknown>;
}

export type ClaimCategory =
  | "fact"
  | "decision"
  | "preference"
  | "procedure"
  | "status"
  | "profile"
  | "knowledge";

export type ClaimStatus =
  | "active"
  | "superseded"
  | "retracted"
  | "contested"
  | "archived";

export type VerificationLevel =
  | "owner_verified"
  | "system_verified"
  | "corroborated"
  | "inferred"
  | "unverified";

export interface ClaimRecord {
  id: string;
  category: ClaimCategory;
  subjectEntityId?: string;
  objectEntityId?: string;
  statement: string;
  status: ClaimStatus;
  verification: VerificationLevel;
  confidence: number;
  salience: number;
  ring: VisibilityRing;
  validFromMs: number;
  validToMs?: number;
  supersededBy?: string;
  tags: string[];
  evidenceIds: string[];
  metadata: Record<string, unknown>;
  createdAtMs: number;
  updatedAtMs: number;
}

export type CommitmentStatus =
  | "candidate"
  | "open"
  | "blocked"
  | "done"
  | "cancelled";

export type CommitmentPriority = "p0" | "p1" | "p2" | "p3";

export interface CommitmentRecord {
  id: string;
  title: string;
  detail: string;
  status: CommitmentStatus;
  priority: CommitmentPriority;
  assigneeEntityId?: string;
  requesterEntityId?: string;
  projectEntityId?: string;
  chatId?: string;
  dueAtMs?: number;
  dedupeKey?: string;
  ring: VisibilityRing;
  verification: VerificationLevel;
  evidenceIds: string[];
  metadata: Record<string, unknown>;
  createdAtMs: number;
  updatedAtMs: number;
  closedAtMs?: number;
}

export type PlaybookStatus = "draft" | "active" | "disabled" | "archived";

export interface PlaybookExample {
  before: string;
  after: string;
  note?: string;
}

export interface PlaybookRecord {
  id: string;
  title: string;
  scope: string;
  triggerConditions: string[];
  instructions: string;
  beforeAfterExamples: PlaybookExample[];
  ring: VisibilityRing;
  verification: VerificationLevel;
  status: PlaybookStatus;
  hitCount: number;
  ownerOverrideCount: number;
  lastHitAtMs?: number;
  evidenceIds: string[];
  metadata: Record<string, unknown>;
  createdAtMs: number;
  updatedAtMs: number;
}

// -------------------- Compiled Wiki & Embeddings --------------------

export interface WikiPageRecord {
  slug: string;
  title: string;
  category: string;
  entityId?: string;
  ring: VisibilityRing;
  humanLocked: boolean;
  summary: string;
  filePath?: string;
  contentHash: string;
  updatedAtMs: number;
}

export interface WikiSectionRecord {
  id: string;
  pageSlug: string;
  heading: string;
  level: number;
  sectionOrder: number;
  content: string;
  ring: VisibilityRing;
  humanLocked: boolean;
  tokenEstimate: number;
  updatedAtMs: number;
}

export type EmbeddingTargetKind = "claim" | "wiki_section" | "playbook" | "commitment";

export interface EmbeddingSearchHit {
  targetId: string;
  score: number;
}

export interface CognitiveStats {
  entities: number;
  aliases: number;
  relations: number;
  evidence: number;
  claimsByStatus: Record<string, number>;
  commitmentsByStatus: Record<string, number>;
  playbooksByStatus: Record<string, number>;
  wikiPages: number;
  wikiSections: number;
  embeddings: number;
  tombstones: number;
}
