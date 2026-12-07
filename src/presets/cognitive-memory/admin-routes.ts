import type { AdminRouteHandler } from "../../kernel/admin-server.js";
import type { AuditStore } from "../../kernel/audit-store.js";
import type { DecisionEngine } from "./decision-engine.js";
import type { InboxKind, InboxStatus, InboxStore } from "./inbox-store.js";
import type { IngestionPipeline, RawSourceType } from "./ingestion.js";
import type {
  MemoryKind,
  MemoryStatus,
  MemoryStore,
  MemoryVerification,
} from "./memory-store.js";
import {
  buildAccessScope,
  isValidVisibilityRing,
  type AccessScope,
  type AudienceMode,
  type VisibilityRing,
} from "./security.js";
import type { TaskRunner } from "./task-runner.js";
import type { TaskExecutor, TaskPriority, TaskStatus, TaskStore } from "./task-store.js";
import type { GitWikiVault, WikiStore } from "./wiki-store.js";

export interface CognitiveAdminRoutesOptions {
  wiki: WikiStore;
  wikiVault?: GitWikiVault;
  memories: MemoryStore;
  tasks: TaskStore;
  taskRunner?: TaskRunner;
  inbox: InboxStore;
  ingestion?: IngestionPipeline;
  decisionEngine?: DecisionEngine;
  auditStore?: AuditStore;
}

function adminScopeFromUrl(url: URL): AccessScope {
  const chatId = url.searchParams.get("chatId") ?? undefined;
  const aud = url.searchParams.get("audience") as AudienceMode | null;
  if (aud === "owner_dm" || aud === "internal_group" || aud === "internal_dm" || aud === "external") {
    return buildAccessScope({ audience: aud, chatId, actorId: "admin" });
  }
  const base = buildAccessScope({ audience: "owner_dm", chatId, actorId: "admin" });
  // When Owner browses Admin Console without specifying a single audience/chatId filter,
  // include all `chat_local:*` rings so list totals match `/api/cognitive/stats` 1:1.
  return chatId ? base : { ...base, includeAllChatLocal: true };
}

/**
 * Clean REST routes (`/api/cognitive/*`) for the 4 independent blocks:
 * - `/api/cognitive/stats`
 * - `/api/cognitive/wiki` & `/api/cognitive/wiki/:slug`
 * - `/api/cognitive/memories` & `/api/cognitive/memories/:id`
 * - `/api/cognitive/tasks`, `/api/cognitive/tasks/:id`, `/api/cognitive/tasks/:id/run`
 * - `/api/cognitive/inbox` & `/api/cognitive/inbox/:id/resolve`
 * - `/api/cognitive/recall/simulate`
 */
export function createCognitiveAdminRoutes(opts: CognitiveAdminRoutesOptions): AdminRouteHandler {
  const { wiki, wikiVault, memories, tasks, taskRunner, inbox, ingestion, decisionEngine, auditStore } = opts;

  return async (ctx) => {
    const { method, pathname, url, readJson, sendJson } = ctx;
    if (!pathname.startsWith("/api/cognitive")) return false;

    // Stats across all 4 blocks
    if (method === "GET" && pathname === "/api/cognitive/stats") {
      sendJson(200, {
        stats: {
          wiki: wiki.count(),
          memoriesByStatus: memories.countByStatus(),
          tasksByStatus: tasks.countByStatus(),
          taskTombstones: tasks.countTombstones(),
          inboxByStatus: inbox.countByStatus(),
        },
      });
      return true;
    }

    // ---- Block 1: Wiki ----
    if (method === "GET" && pathname === "/api/cognitive/wiki") {
      sendJson(200, { pages: wiki.listPages(adminScopeFromUrl(url), 200) });
      return true;
    }

    const wikiMatch = pathname.match(/^\/api\/cognitive\/wiki\/(.+)$/);
    if (wikiMatch) {
      const slug = decodeURIComponent(wikiMatch[1]!);
      if (method === "GET") {
        const res = wiki.getPage(slug, adminScopeFromUrl(url));
        const rawMarkdown = wikiVault ? wikiVault.readRaw(slug) : null;
        sendJson(res.page || rawMarkdown !== null ? 200 : 404, { ...res, rawMarkdown });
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
        const saved = wikiVault.writeManualPage({ slug, markdown, store: wiki });
        sendJson(200, {
          slug,
          filePath: saved.filePath,
          sectionCount: saved.parsed.sections.length,
          humanLocked: Boolean(saved.parsed.frontmatter.human_locked),
        });
        return true;
      }
      if (method === "PATCH") {
        if (!wikiVault) {
          sendJson(501, { error: "wiki_vault_not_configured" });
          return true;
        }
        const body = await readJson();
        const targetRing = typeof body.ring === "string" ? body.ring.trim() : "";
        if (!isValidVisibilityRing(targetRing)) {
          sendJson(400, { error: "valid_ring_required" });
          return true;
        }
        const actor = typeof body.actorId === "string" ? body.actorId : "owner_admin";
        const res = wikiVault.setPageRing({ slug, ring: targetRing, store: wiki });
        if (res.updated) {
          auditStore?.recordAction({
            category: "cognitive",
            action: "wiki.change_ring",
            actorId: actor,
            target: slug,
            summary: `Changed wiki ${slug} ring to ${targetRing}`,
          });
        }
        sendJson(res.updated ? 200 : 404, { ...res, slug });
        return true;
      }
      if (method === "DELETE") {
        const deleted = wikiVault
          ? wikiVault.deletePage(slug, wiki).deleted
          : wiki.deletePage(slug);
        sendJson(deleted ? 200 : 404, { deleted, slug });
        return true;
      }
    }

    // ---- Block 2: Memories ----
    if (method === "GET" && pathname === "/api/cognitive/memories") {
      sendJson(200, {
        memories: memories.list(
          {
            kind: (url.searchParams.get("kind") as MemoryKind | null) ?? undefined,
            status: (url.searchParams.get("status") as MemoryStatus | null) ?? undefined,
            subject: url.searchParams.get("subject") ?? undefined,
            query: url.searchParams.get("q") ?? undefined,
            limit: parseIntSafe(url.searchParams.get("limit"), 100),
          },
          adminScopeFromUrl(url)
        ),
      });
      return true;
    }

    if (method === "POST" && pathname === "/api/cognitive/memories") {
      const body = await readJson();
      const content = String(body.content ?? "").trim();
      if (!content) {
        sendJson(400, { error: "content_required" });
        return true;
      }
      const ring: VisibilityRing =
        typeof body.ring === "string" && isValidVisibilityRing(body.ring) ? body.ring : "owner_private";
      const item = memories.add({
        kind: (typeof body.kind === "string" ? body.kind : "fact") as MemoryKind,
        subject: typeof body.subject === "string" ? body.subject : "",
        aliases: Array.isArray(body.aliases) ? body.aliases.map(String) : [],
        content,
        verification: (typeof body.verification === "string"
          ? body.verification
          : "owner_verified") as MemoryVerification,
        ring,
        sourceRef: typeof body.sourceRef === "string" && body.sourceRef.trim() ? body.sourceRef : "manual:admin",
        sourceExcerpt: typeof body.sourceExcerpt === "string" ? body.sourceExcerpt : content,
        tags: Array.isArray(body.tags) ? body.tags.map(String) : [],
      });
      auditStore?.recordAction({
        category: "cognitive",
        action: "memory.create",
        target: item.id,
        summary: `Created ${item.kind} memory (${item.ring})`,
      });
      sendJson(201, { memory: item });
      return true;
    }

    const memMatch = pathname.match(/^\/api\/cognitive\/memories\/([^/]+)$/);
    if (method === "PATCH" && memMatch) {
      const id = decodeURIComponent(memMatch[1]!);
      const body = await readJson();
      let item = memories.update(id, {
        content: typeof body.content === "string" ? body.content : undefined,
        subject: typeof body.subject === "string" ? body.subject : undefined,
        aliases: Array.isArray(body.aliases) ? body.aliases.map(String) : undefined,
        status: typeof body.status === "string" ? (body.status as MemoryStatus) : undefined,
        verification:
          typeof body.verification === "string" ? (body.verification as MemoryVerification) : undefined,
        tags: Array.isArray(body.tags) ? body.tags.map(String) : undefined,
      });
      if (item && typeof body.promoteRing === "string" && isValidVisibilityRing(body.promoteRing)) {
        const actor = typeof body.actorId === "string" ? body.actorId : "owner_admin";
        item = memories.promoteRing(id, body.promoteRing, actor);
        auditStore?.recordAction({
          category: "cognitive",
          action: "memory.promote_ring",
          actorId: actor,
          target: id,
          summary: `Promoted memory ${id} to ${body.promoteRing}`,
        });
      }
      sendJson(item ? 200 : 404, { memory: item });
      return true;
    }

    // ---- Block 3: Work Tasks ----
    if (method === "GET" && pathname === "/api/cognitive/tasks") {
      sendJson(200, {
        tasks: tasks.list(
          {
            status: (url.searchParams.get("status") as TaskStatus | null) ?? undefined,
            executor: (url.searchParams.get("executor") as TaskExecutor | null) ?? undefined,
            category: url.searchParams.get("category") ?? undefined,
            project: url.searchParams.get("project") ?? undefined,
            chatId: url.searchParams.get("chatId") ?? undefined,
            limit: parseIntSafe(url.searchParams.get("limit"), 100),
          },
          adminScopeFromUrl(url)
        ),
      });
      return true;
    }

    if (method === "POST" && pathname === "/api/cognitive/tasks") {
      const body = await readJson();
      const title = String(body.title ?? "").trim();
      if (!title) {
        sendJson(400, { error: "title_required" });
        return true;
      }
      const ring: VisibilityRing =
        typeof body.ring === "string" && isValidVisibilityRing(body.ring) ? body.ring : "owner_private";
      const res = tasks.upsert({
        title,
        detail: typeof body.detail === "string" ? body.detail : "",
        category: typeof body.category === "string" ? body.category : "general",
        priority: (typeof body.priority === "string" ? body.priority : "p2") as TaskPriority,
        executor: (typeof body.executor === "string" ? body.executor : "human") as TaskExecutor,
        strategy: typeof body.strategy === "string" ? body.strategy : undefined,
        project: typeof body.project === "string" ? body.project : undefined,
        chatId: typeof body.chatId === "string" ? body.chatId : undefined,
        threadRef: typeof body.threadRef === "string" ? body.threadRef : undefined,
        sourceRef: typeof body.sourceRef === "string" ? body.sourceRef : undefined,
        dedupeKey: typeof body.dedupeKey === "string" ? body.dedupeKey : undefined,
        ring,
        forceReopen: Boolean(body.forceReopen),
      });
      sendJson(res.task ? 201 : 200, res);
      return true;
    }

    const taskRunMatch = pathname.match(/^\/api\/cognitive\/tasks\/([^/]+)\/run$/);
    if (method === "POST" && taskRunMatch) {
      if (!taskRunner) {
        sendJson(501, { error: "task_runner_not_configured" });
        return true;
      }
      const id = decodeURIComponent(taskRunMatch[1]!);
      const body = await readJson();
      const task = await taskRunner.runTask(
        id,
        typeof body.strategy === "string" ? body.strategy : undefined
      );
      sendJson(task ? 200 : 404, { task });
      return true;
    }

    const taskMatch = pathname.match(/^\/api\/cognitive\/tasks\/([^/]+)$/);
    if (method === "PATCH" && taskMatch) {
      const id = decodeURIComponent(taskMatch[1]!);
      const body = await readJson();
      const task = tasks.update(id, {
        status: typeof body.status === "string" ? (body.status as TaskStatus) : undefined,
        priority: typeof body.priority === "string" ? (body.priority as TaskPriority) : undefined,
        executor: typeof body.executor === "string" ? (body.executor as TaskExecutor) : undefined,
        strategy: typeof body.strategy === "string" ? body.strategy : undefined,
        closeReason: typeof body.closeReason === "string" ? body.closeReason : undefined,
      });
      sendJson(task ? 200 : 404, { task });
      return true;
    }

    // ---- Block 4: Human Inbox ----
    if (method === "GET" && pathname === "/api/cognitive/inbox") {
      sendJson(200, {
        items: inbox.list(
          {
            status: (url.searchParams.get("status") as InboxStatus | null) ?? undefined,
            kind: (url.searchParams.get("kind") as InboxKind | null) ?? undefined,
            parentTaskId: url.searchParams.get("parentTaskId") ?? undefined,
            limit: parseIntSafe(url.searchParams.get("limit"), 100),
          },
          adminScopeFromUrl(url)
        ),
      });
      return true;
    }

    const inboxResolveMatch = pathname.match(/^\/api\/cognitive\/inbox\/([^/]+)\/resolve$/);
    if (method === "POST" && inboxResolveMatch) {
      const id = decodeURIComponent(inboxResolveMatch[1]!);
      const body = await readJson();
      const item = await inbox.resolve(id, {
        chosenOptionId: typeof body.chosenOptionId === "string" ? body.chosenOptionId : undefined,
        note: typeof body.note === "string" ? body.note : undefined,
        respondedBy: typeof body.respondedBy === "string" ? body.respondedBy : "admin",
      });
      sendJson(item ? 200 : 404, { item });
      return true;
    }

    // ---- Recall Simulator (Dry-Run under any Ring perspective) ----
    if (method === "POST" && pathname === "/api/cognitive/recall/simulate") {
      const body = await readJson();
      const query = String(body.query ?? "").trim();
      if (!query) {
        sendJson(400, { error: "query_required" });
        return true;
      }
      const audience = (typeof body.audience === "string" ? body.audience : "owner_dm") as AudienceMode;
      const chatId = typeof body.chatId === "string" ? body.chatId : undefined;
      const scope = buildAccessScope({ audience, chatId, actorId: "recall_simulator" });
      const result = await memories.recall({
        query,
        scope,
        limit: typeof body.limit === "number" ? body.limit : 8,
        includeHistorical: Boolean(body.includeHistorical),
        skipDecisionRerank: Boolean(body.skipDecisionRerank),
        decisionEngine,
        auditStore,
        simulate: true,
      });
      sendJson(200, { scope, ...result });
      return true;
    }

    // ---- Generic Production Ingestion Endpoints ----
    if (method === "POST" && pathname === "/api/cognitive/command") {
      if (!ingestion) {
        sendJson(501, { error: "ingestion_not_configured" });
        return true;
      }
      const body = await readJson();
      const text = String(body.text ?? "").trim();
      if (!text) {
        sendJson(400, { error: "text_required" });
        return true;
      }
      const report = await ingestion.ingestCommand(text, {
        ring:
          typeof body.ring === "string" && isValidVisibilityRing(body.ring) ? body.ring : undefined,
        chatId: typeof body.chatId === "string" ? body.chatId : undefined,
        author: typeof body.author === "string" ? body.author : "admin",
      });
      sendJson(report ? 200 : 400, report ? { report } : { error: "unrecognized_command" });
      return true;
    }

    if (method === "POST" && pathname === "/api/cognitive/ingest") {
      if (!ingestion) {
        sendJson(501, { error: "ingestion_not_configured" });
        return true;
      }
      const body = await readJson();
      if (typeof body.uri === "string" && body.uri.trim()) {
        const report = await ingestion.ingestUri(body.uri.trim(), {
          defaultRing:
            typeof body.ring === "string" && isValidVisibilityRing(body.ring) ? body.ring : undefined,
          chatId: typeof body.chatId === "string" ? body.chatId : undefined,
          author: typeof body.author === "string" ? body.author : "admin",
          force: Boolean(body.force),
          allowDocumentTasks: Boolean(body.allowDocumentTasks),
        });
        sendJson(200, { report });
        return true;
      }
      const text = String(body.text ?? "").trim();
      if (!text) {
        sendJson(400, { error: "uri_or_text_required" });
        return true;
      }
      const report = await ingestion.ingest(
        {
          sourceType: (typeof body.sourceType === "string" ? body.sourceType : "document") as RawSourceType,
          sourceId: typeof body.sourceId === "string" ? body.sourceId : `api:${Date.now()}`,
          revision: typeof body.revision === "string" ? body.revision : undefined,
          sourceRef: typeof body.sourceRef === "string" ? body.sourceRef : "api:ingest",
          ring:
            typeof body.ring === "string" && isValidVisibilityRing(body.ring) ? body.ring : undefined,
          secLabel: typeof body.secLabel === "string" ? body.secLabel : undefined,
          chatId: typeof body.chatId === "string" ? body.chatId : undefined,
          threadRef: typeof body.threadRef === "string" ? body.threadRef : undefined,
          title: typeof body.title === "string" ? body.title : undefined,
          text,
        },
        {
          force: Boolean(body.force),
          allowDocumentTasks: Boolean(body.allowDocumentTasks),
        }
      );
      sendJson(200, { report });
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
