import type { AdminRouteHandler } from "../../kernel/admin-server.js";
import type { DraftStatus } from "./chat-store.js";
import type { ChatProxyOrchestrator } from "./orchestrator.js";
import type { PolicyConfig } from "./policy-engine.js";
import type { InboundMessageEvent } from "./types.js";

/**
 * Pluggable `AdminRouteHandler[]` mounting Chat Proxy endpoints onto the universal
 * Layer 1 `AdminHttpServer`:
 * - GET  /api/chat/snapshot
 * - GET  /api/chat/policy
 * - PUT  /api/chat/policy
 * - POST /api/chat/policy/simulate
 * - GET  /api/chat/drafts?status=...
 * - POST /api/chat/drafts/:id/approve
 * - POST /api/chat/drafts/:id/edit
 * - POST /api/chat/drafts/:id/reject
 */
export function createChatProxyAdminRoutes(
  orchestrator: ChatProxyOrchestrator
): AdminRouteHandler[] {
  const handler: AdminRouteHandler = async (ctx) => {
    const { method, pathname, url } = ctx;

    if (method === "GET" && pathname === "/api/chat/snapshot") {
      ctx.sendJson(200, orchestrator.getSnapshot());
      return true;
    }

    if (method === "GET" && pathname === "/api/chat/policy") {
      ctx.sendJson(200, {
        revision: orchestrator.getSnapshot().policyRevision,
        config: orchestrator.getPolicyConfig(),
      });
      return true;
    }

    if (method === "PUT" && pathname === "/api/chat/policy") {
      const body = await ctx.readJson();
      const config = (body.config ?? body) as PolicyConfig;
      const revision = orchestrator.updatePolicy(config);
      ctx.sendJson(200, { ok: true, revision });
      return true;
    }

    if (method === "POST" && pathname === "/api/chat/policy/simulate") {
      const body = await ctx.readJson();
      const event = body.event as InboundMessageEvent | undefined;
      if (!event || typeof event !== "object") {
        ctx.sendJson(400, { error: "event_required" });
        return true;
      }
      const topicPresence = Boolean(body.topicPresence);
      const result = orchestrator.simulatePolicy(event, { topicPresence });
      ctx.sendJson(200, result);
      return true;
    }

    if (method === "GET" && pathname === "/api/chat/drafts") {
      const status = (url.searchParams.get("status") ?? undefined) as DraftStatus | undefined;
      const limitRaw = url.searchParams.get("limit");
      const limit = limitRaw ? Math.max(1, Math.min(500, Number.parseInt(limitRaw, 10) || 50)) : 50;
      ctx.sendJson(200, { drafts: orchestrator.listDrafts(status, limit) });
      return true;
    }

    const draftMatch = pathname.match(/^\/api\/chat\/drafts\/([^/]+)\/(approve|edit|reject)$/);
    if (method === "POST" && draftMatch) {
      const draftId = decodeURIComponent(draftMatch[1]!);
      const verb = draftMatch[2]!;
      const body = await ctx.readJson();
      const action =
        verb === "approve"
          ? "draft.approve"
          : verb === "edit"
            ? "draft.edit_and_send"
            : "draft.reject";
      await orchestrator.handleGatewayEvent({
        type: "control.action",
        seq: 0,
        traceId: `admin_${draftId}_${Date.now()}`,
        accountId: String(body.accountId ?? "admin"),
        eventTimeMs: Date.now(),
        action,
        payload: {
          draftId,
          ...(typeof body.text === "string" ? { text: body.text } : {}),
        },
      });
      ctx.sendJson(200, { draft: orchestrator.chatStore.getDraft(draftId) });
      return true;
    }

    if (method === "GET" && pathname === "/api/chat/audit/inbound") {
      const sinceRaw = url.searchParams.get("sinceMs");
      const untilRaw = url.searchParams.get("untilMs");
      const sinceMs = sinceRaw ? Number.parseInt(sinceRaw, 10) : undefined;
      const untilMs = untilRaw ? Number.parseInt(untilRaw, 10) : undefined;
      const limitRaw = url.searchParams.get("limit");
      const offsetRaw = url.searchParams.get("offset");
      const records = orchestrator.chatStore.listInboundAudit({
        chatId: url.searchParams.get("chatId") ?? undefined,
        senderId: url.searchParams.get("senderId") ?? undefined,
        verdict: url.searchParams.get("verdict") ?? undefined,
        query: url.searchParams.get("q") ?? undefined,
        sinceMs: sinceMs && Number.isFinite(sinceMs) ? sinceMs : undefined,
        untilMs: untilMs && Number.isFinite(untilMs) ? untilMs : undefined,
        limit: limitRaw ? Math.max(1, Math.min(500, Number.parseInt(limitRaw, 10) || 100)) : 100,
        offset: offsetRaw ? Math.max(0, Number.parseInt(offsetRaw, 10) || 0) : 0,
      });
      ctx.sendJson(200, { records });
      return true;
    }

    if (method === "GET" && pathname === "/api/chat/audit/stats") {
      const hoursRaw = url.searchParams.get("windowHours");
      const windowHours = hoursRaw
        ? Math.max(1, Math.min(24 * 90, Number.parseInt(hoursRaw, 10) || 24))
        : 24;
      const sinceMs = Date.now() - windowHours * 3600_000;
      ctx.sendJson(200, orchestrator.chatStore.getInboundStats(sinceMs));
      return true;
    }

    if (method === "GET" && pathname === "/api/chat/audit/export") {
      const format = url.searchParams.get("format") === "csv" ? "csv" : "jsonl";
      const sinceRaw = url.searchParams.get("sinceMs");
      const sinceMs = sinceRaw ? Number.parseInt(sinceRaw, 10) : undefined;
      const content = orchestrator.chatStore.exportInboundAudit(format, {
        chatId: url.searchParams.get("chatId") ?? undefined,
        senderId: url.searchParams.get("senderId") ?? undefined,
        verdict: url.searchParams.get("verdict") ?? undefined,
        query: url.searchParams.get("q") ?? undefined,
        sinceMs: sinceMs && Number.isFinite(sinceMs) ? sinceMs : undefined,
        limit: 500,
      });
      const mime =
        format === "csv" ? "text/csv; charset=utf-8" : "application/x-ndjson; charset=utf-8";
      ctx.res.writeHead(200, {
        "content-type": mime,
        "content-disposition": `attachment; filename="audit-inbound.${format}"`,
        "content-length": Buffer.byteLength(content),
      });
      ctx.res.end(content);
      return true;
    }

    return false;
  };

  return [handler];
}
