import type { AdminRouteHandler } from "../../kernel/admin-server.js";
import type { AuditStore } from "../../kernel/audit-store.js";
import type { CognitiveRetrievalEngine } from "./retrieval-engine.js";
import type { CognitiveStore } from "./store.js";
import {
  buildAccessScope,
  isValidVisibilityRing,
  type AccessScope,
  type AudienceMode,
  type ClaimCategory,
  type ClaimStatus,
  type CommitmentPriority,
  type CommitmentStatus,
  type EntityKind,
  type PlaybookStatus,
  type VerificationLevel,
  type VisibilityRing,
} from "./types.js";
import type { GitWikiVault } from "./wiki-vault.js";

export interface CognitiveAdminRoutesOptions {
  store: CognitiveStore;
  retrieval: CognitiveRetrievalEngine;
  wikiVault?: GitWikiVault;
  auditStore?: AuditStore;
}

const OWNER_ADMIN_SCOPE: AccessScope = buildAccessScope({
  audience: "owner_dm",
  actorId: "admin",
});

function scopeForAdminQuery(url: URL): AccessScope {
  const chatId = url.searchParams.get("chatId") ?? undefined;
  const audienceParam = url.searchParams.get("audience") as AudienceMode | null;
  if (
    audienceParam === "owner_dm" ||
    audienceParam === "internal_group" ||
    audienceParam === "internal_dm" ||
    audienceParam === "external"
  ) {
    return buildAccessScope({ audience: audienceParam, chatId, actorId: "admin" });
  }
  // Admin Console views Owner scope + optional specific chat_local ring
  if (chatId) {
    return buildAccessScope({ audience: "owner_dm", chatId, actorId: "admin" });
  }
  // Include all rings visible in DB for Owner admin browsing if requested via includeAllChats=1
  return OWNER_ADMIN_SCOPE;
}

/**
 * Generic REST Control-Plane routes (`/api/cognitive/*`) mounted onto Layer 1 `AdminHttpServer`.
 */
export function createCognitiveAdminRoutes(opts: CognitiveAdminRoutesOptions): AdminRouteHandler {
  const { store, retrieval, wikiVault, auditStore } = opts;

  return async (ctx) => {
    const { method, pathname, url, readJson, sendJson } = ctx;
    if (!pathname.startsWith("/api/cognitive")) return false;

    // 1. Stats
    if (method === "GET" && pathname === "/api/cognitive/stats") {
      sendJson(200, { stats: store.getStats() });
      return true;
    }

    // 2. Entities
    if (method === "GET" && pathname === "/api/cognitive/entities") {
      const scope = scopeForAdminQuery(url);
      const kind = (url.searchParams.get("kind") as EntityKind | null) ?? undefined;
      const query = url.searchParams.get("q") ?? undefined;
      const limit = parseIntSafe(url.searchParams.get("limit"), 100);
      sendJson(200, { entities: store.listEntities({ kind, query, limit }, scope) });
      return true;
    }

    if (method === "POST" && pathname === "/api/cognitive/entities") {
      const body = await readJson();
      const canonicalName = String(body.canonicalName ?? "").trim();
      const kind = String(body.kind ?? "concept") as EntityKind;
      if (!canonicalName) {
        sendJson(400, { error: "canonicalName_required" });
        return true;
      }
      const entity = store.upsertEntity({
        id: typeof body.id === "string" ? body.id : undefined,
        kind,
        canonicalName,
        externalId: typeof body.externalId === "string" ? body.externalId : undefined,
        summary: typeof body.summary === "string" ? body.summary : "",
        ring:
          typeof body.ring === "string" && isValidVisibilityRing(body.ring)
            ? body.ring
            : "team_shared",
        aliases: Array.isArray(body.aliases) ? body.aliases.map(String) : undefined,
        metadata: isPlainObject(body.metadata) ? body.metadata : undefined,
      });
      sendJson(201, { entity });
      return true;
    }

    const aliasMatch = pathname.match(/^\/api\/cognitive\/entities\/([^/]+)\/aliases$/);
    if (method === "POST" && aliasMatch) {
      const entityId = decodeURIComponent(aliasMatch[1]!);
      const body = await readJson();
      const alias = String(body.alias ?? "").trim();
      if (!alias) {
        sendJson(400, { error: "alias_required" });
        return true;
      }
      const record = store.addEntityAlias(
        entityId,
        alias,
        typeof body.source === "string" ? body.source : "admin"
      );
      sendJson(201, { alias: record });
      return true;
    }

    const dossierMatch = pathname.match(/^\/api\/cognitive\/entities\/([^/]+)\/dossier$/);
    if (method === "GET" && dossierMatch) {
      const entityId = decodeURIComponent(dossierMatch[1]!);
      const dossier = store.getEntityDossier(entityId, scopeForAdminQuery(url));
      sendJson(dossier.entity ? 200 : 404, dossier);
      return true;
    }

    // 3. Claims
    if (method === "GET" && pathname === "/api/cognitive/claims") {
      const scope = scopeForAdminQuery(url);
      const status = (url.searchParams.get("status") as ClaimStatus | null) ?? undefined;
      const category = (url.searchParams.get("category") as ClaimCategory | null) ?? undefined;
      const subjectEntityId = url.searchParams.get("entityId") ?? undefined;
      const query = url.searchParams.get("q") ?? undefined;
      const limit = parseIntSafe(url.searchParams.get("limit"), 100);
      const offset = parseIntSafe(url.searchParams.get("offset"), 0);
      sendJson(200, {
        claims: store.listClaims({ status, category, subjectEntityId, query, limit, offset }, scope),
      });
      return true;
    }

    if (method === "POST" && pathname === "/api/cognitive/claims") {
      const body = await readJson();
      const statement = String(body.statement ?? "").trim();
      if (!statement) {
        sendJson(400, { error: "statement_required" });
        return true;
      }
      const ring: VisibilityRing =
        typeof body.ring === "string" && isValidVisibilityRing(body.ring)
          ? body.ring
          : "owner_private";
      const claim = store.createClaim({
        category: (typeof body.category === "string" ? body.category : "fact") as ClaimCategory,
        subjectEntityId: typeof body.subjectEntityId === "string" ? body.subjectEntityId : undefined,
        objectEntityId: typeof body.objectEntityId === "string" ? body.objectEntityId : undefined,
        statement,
        verification: (typeof body.verification === "string"
          ? body.verification
          : "owner_verified") as VerificationLevel,
        confidence: typeof body.confidence === "number" ? body.confidence : 0.95,
        salience: typeof body.salience === "number" ? body.salience : 0.7,
        ring,
        tags: Array.isArray(body.tags) ? body.tags.map(String) : undefined,
        evidenceIds: Array.isArray(body.evidenceIds) ? body.evidenceIds.map(String) : undefined,
        inlineEvidence:
          !Array.isArray(body.evidenceIds) || body.evidenceIds.length === 0
            ? {
                sourceKind: "manual",
                excerpt:
                  typeof body.evidenceExcerpt === "string" && body.evidenceExcerpt.trim()
                    ? body.evidenceExcerpt
                    : statement,
                authorName: typeof body.actorId === "string" ? body.actorId : "owner",
                ring,
              }
            : undefined,
        explicitOwnerPromotion: Boolean(body.explicitOwnerPromotion),
        metadata: isPlainObject(body.metadata) ? body.metadata : undefined,
      });
      auditStore?.recordAction({
        category: "cognitive",
        action: "claim.create",
        target: claim.id,
        summary: `Created claim (${claim.ring}): ${claim.statement.slice(0, 80)}`,
        details: { claimId: claim.id, ring: claim.ring, category: claim.category },
      });
      sendJson(201, { claim });
      return true;
    }

    const claimMatch = pathname.match(/^\/api\/cognitive\/claims\/([^/]+)$/);
    if (method === "PATCH" && claimMatch) {
      const id = decodeURIComponent(claimMatch[1]!);
      const body = await readJson();
      let claim = store.updateClaim(id, {
        statement: typeof body.statement === "string" ? body.statement : undefined,
        status: typeof body.status === "string" ? (body.status as ClaimStatus) : undefined,
        verification:
          typeof body.verification === "string"
            ? (body.verification as VerificationLevel)
            : undefined,
        confidence: typeof body.confidence === "number" ? body.confidence : undefined,
        salience: typeof body.salience === "number" ? body.salience : undefined,
        tags: Array.isArray(body.tags) ? body.tags.map(String) : undefined,
      });
      if (claim && typeof body.promoteRing === "string" && isValidVisibilityRing(body.promoteRing)) {
        const actor = typeof body.actorId === "string" ? body.actorId : "owner_admin";
        claim = store.promoteClaimRing(id, body.promoteRing, actor);
        auditStore?.recordAction({
          category: "cognitive",
          action: "claim.promote_ring",
          actorId: actor,
          target: id,
          summary: `Promoted claim ${id} to ring ${body.promoteRing}`,
          details: { claimId: id, targetRing: body.promoteRing },
        });
      }
      sendJson(claim ? 200 : 404, { claim });
      return true;
    }

    // 4. Commitments (Todos)
    if (method === "GET" && pathname === "/api/cognitive/commitments") {
      const scope = scopeForAdminQuery(url);
      const status = (url.searchParams.get("status") as CommitmentStatus | null) ?? undefined;
      const chatId = url.searchParams.get("chatId") ?? undefined;
      const limit = parseIntSafe(url.searchParams.get("limit"), 100);
      sendJson(200, {
        commitments: store.listCommitments({ status, chatId, limit }, scope),
      });
      return true;
    }

    if (method === "POST" && pathname === "/api/cognitive/commitments") {
      const body = await readJson();
      const title = String(body.title ?? "").trim();
      if (!title) {
        sendJson(400, { error: "title_required" });
        return true;
      }
      const ring: VisibilityRing =
        typeof body.ring === "string" && isValidVisibilityRing(body.ring)
          ? body.ring
          : "owner_private";
      const res = store.upsertCommitment({
        title,
        detail: typeof body.detail === "string" ? body.detail : "",
        status: (typeof body.status === "string" ? body.status : "open") as CommitmentStatus,
        priority: (typeof body.priority === "string" ? body.priority : "p2") as CommitmentPriority,
        assigneeEntityId:
          typeof body.assigneeEntityId === "string" ? body.assigneeEntityId : undefined,
        requesterEntityId:
          typeof body.requesterEntityId === "string" ? body.requesterEntityId : undefined,
        projectEntityId:
          typeof body.projectEntityId === "string" ? body.projectEntityId : undefined,
        chatId: typeof body.chatId === "string" ? body.chatId : undefined,
        dueAtMs: typeof body.dueAtMs === "number" ? body.dueAtMs : undefined,
        dedupeKey: typeof body.dedupeKey === "string" ? body.dedupeKey : undefined,
        ring,
        verification: (typeof body.verification === "string"
          ? body.verification
          : "owner_verified") as VerificationLevel,
        forceReopen: Boolean(body.forceReopen),
      });
      sendJson(res.skippedByTombstone ? 200 : 201, res);
      return true;
    }

    const commitMatch = pathname.match(/^\/api\/cognitive\/commitments\/([^/]+)$/);
    if (method === "PATCH" && commitMatch) {
      const id = decodeURIComponent(commitMatch[1]!);
      const body = await readJson();
      const status = String(body.status ?? "").trim() as CommitmentStatus;
      if (!status) {
        sendJson(400, { error: "status_required" });
        return true;
      }
      const commitment = store.transitionCommitment(id, status, {
        reason: typeof body.reason === "string" ? body.reason : undefined,
        priority: typeof body.priority === "string" ? (body.priority as CommitmentPriority) : undefined,
        dueAtMs:
          body.dueAtMs === null
            ? null
            : typeof body.dueAtMs === "number"
              ? body.dueAtMs
              : undefined,
      });
      sendJson(commitment ? 200 : 404, { commitment });
      return true;
    }

    // 5. Playbooks
    if (method === "GET" && pathname === "/api/cognitive/playbooks") {
      const scope = scopeForAdminQuery(url);
      const status = (url.searchParams.get("status") as PlaybookStatus | null) ?? undefined;
      sendJson(200, { playbooks: store.listPlaybooks({ status }, scope) });
      return true;
    }

    if (method === "POST" && pathname === "/api/cognitive/playbooks") {
      const body = await readJson();
      const title = String(body.title ?? "").trim();
      const instructions = String(body.instructions ?? "").trim();
      if (!title || !instructions) {
        sendJson(400, { error: "title_and_instructions_required" });
        return true;
      }
      const playbook = store.upsertPlaybook({
        title,
        scope: typeof body.scope === "string" ? body.scope : "global",
        triggerConditions: Array.isArray(body.triggerConditions)
          ? body.triggerConditions.map(String)
          : [],
        instructions,
        ring:
          typeof body.ring === "string" && isValidVisibilityRing(body.ring)
            ? body.ring
            : "owner_private",
        verification: (typeof body.verification === "string"
          ? body.verification
          : "owner_verified") as VerificationLevel,
        status: (typeof body.status === "string" ? body.status : "active") as PlaybookStatus,
      });
      sendJson(201, { playbook });
      return true;
    }

    const pbMatch = pathname.match(/^\/api\/cognitive\/playbooks\/([^/]+)$/);
    if (method === "PATCH" && pbMatch) {
      const id = decodeURIComponent(pbMatch[1]!);
      const body = await readJson();
      const playbook = store.updatePlaybook(id, {
        title: typeof body.title === "string" ? body.title : undefined,
        scope: typeof body.scope === "string" ? body.scope : undefined,
        triggerConditions: Array.isArray(body.triggerConditions)
          ? body.triggerConditions.map(String)
          : undefined,
        instructions: typeof body.instructions === "string" ? body.instructions : undefined,
        ring:
          typeof body.ring === "string" && isValidVisibilityRing(body.ring)
            ? body.ring
            : undefined,
        status: typeof body.status === "string" ? (body.status as PlaybookStatus) : undefined,
      });
      sendJson(playbook ? 200 : 404, { playbook });
      return true;
    }

    // 6. Wiki Vault & Pages
    if (method === "GET" && pathname === "/api/cognitive/wiki") {
      sendJson(200, { pages: store.listWikiPages(scopeForAdminQuery(url), 200) });
      return true;
    }

    const wikiMatch = pathname.match(/^\/api\/cognitive\/wiki\/(.+)$/);
    if (wikiMatch) {
      const slug = decodeURIComponent(wikiMatch[1]!);
      if (method === "GET") {
        const res = store.getWikiPage(slug, scopeForAdminQuery(url));
        const rawMarkdown = wikiVault ? wikiVault.readRaw(slug) : null;
        sendJson(res.page || rawMarkdown !== null ? 200 : 404, {
          ...res,
          rawMarkdown,
        });
        return true;
      }
      if (method === "PUT") {
        if (!wikiVault) {
          sendJson(501, { error: "wiki_vault_not_configured" });
          return true;
        }
        const body = await readJson();
        const markdown = String(body.markdown ?? "");
        if (!markdown.trim()) {
          sendJson(400, { error: "markdown_required" });
          return true;
        }
        const saved = wikiVault.writeManualPage({ slug, markdown, store });
        sendJson(200, {
          slug,
          filePath: saved.filePath,
          sectionCount: saved.parsed.sections.length,
          humanLocked: Boolean(saved.parsed.frontmatter.human_locked),
        });
        return true;
      }
    }

    // 7. Recall Simulator (Dry-Run Funnel under any chosen Visibility Ring perspective)
    if (method === "POST" && pathname === "/api/cognitive/recall/simulate") {
      const body = await readJson();
      const query = String(body.query ?? "").trim();
      if (!query) {
        sendJson(400, { error: "query_required" });
        return true;
      }
      const audience = (typeof body.audience === "string"
        ? body.audience
        : "owner_dm") as AudienceMode;
      const chatId = typeof body.chatId === "string" ? body.chatId : undefined;
      const scope = buildAccessScope({ audience, chatId, actorId: "recall_simulator" });
      const result = await retrieval.recall({
        query,
        scope,
        limit: typeof body.limit === "number" ? body.limit : 8,
        includeHistorical: Boolean(body.includeHistorical),
        skipDecisionRerank: Boolean(body.skipDecisionRerank),
        simulate: true,
      });
      sendJson(200, {
        scope,
        items: result.items,
        linkedEntities: result.linkedEntities,
        hasContested: result.hasContested,
        fallbackUsed: result.fallbackUsed,
        funnel: result.funnel,
      });
      return true;
    }

    return false;
  };
}

function parseIntSafe(raw: string | null, fallback: number): number {
  if (!raw) return fallback;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) ? n : fallback;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return Boolean(v && typeof v === "object" && !Array.isArray(v));
}
