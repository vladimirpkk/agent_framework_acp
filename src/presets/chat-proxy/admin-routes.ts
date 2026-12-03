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

    return false;
  };

  return [handler];
}
