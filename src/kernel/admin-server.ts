import { timingSafeEqual } from "node:crypto";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import type { HumanEscalationBroker } from "./human-escalation.js";
import type { PermissionBroker } from "./permission-broker.js";
import type { SessionRuntime } from "./session-runtime.js";

export interface AdminRouteContext {
  method: string;
  pathname: string;
  url: URL;
  req: IncomingMessage;
  res: ServerResponse;
  readJson: () => Promise<Record<string, unknown>>;
  sendJson: (status: number, body: unknown) => void;
}

/**
 * Pluggable route handler allowing domain presets to mount extra control-plane
 * endpoints onto the universal `AdminHttpServer`.
 * Return `true` if the route was handled, or `false` to continue matching.
 */
export type AdminRouteHandler = (ctx: AdminRouteContext) => Promise<boolean> | boolean;

export interface AdminHttpServerOptions {
  runtime: SessionRuntime;
  permissionBroker?: PermissionBroker;
  escalationBroker?: HumanEscalationBroker;
  /** Bind host. Defaults to `"127.0.0.1"` (loopback-only for safety). */
  host?: string;
  /** Bind port. Defaults to `0` (ephemeral) unless specified. */
  port?: number;
  /** Optional Bearer token (also accepted via `?token=` for EventSource SSE). */
  authToken?: string;
  /** Optional CORS Access-Control-Allow-Origin header for separate frontend consoles. */
  corsOrigin?: string;
  /** Optional domain-specific route extensions. */
  extraRoutes?: AdminRouteHandler[];
}

/**
 * Universal Control-Plane HTTP + SSE Server for Layer 1 `SessionRuntime`:
 * - GET  /api/health
 * - GET  /api/snapshot
 * - GET  /api/events                      (live SSE stream from ObservabilityBus)
 * - GET  /api/traces/:traceId
 * - GET  /api/results
 * - GET  /api/sessions
 * - GET  /api/sessions/past?workerId=...
 * - POST /api/sessions/attach
 * - POST /api/turns/:id/break
 * - GET  /api/permissions/pending
 * - POST /api/permissions/:id/respond
 * - GET  /api/escalations
 * - POST /api/escalations/:id/respond
 */
export class AdminHttpServer {
  private server: http.Server | null = null;
  private boundPort = 0;
  private readonly sseClients = new Set<ServerResponse>();
  private readonly extraRoutes: AdminRouteHandler[];

  constructor(private readonly opts: AdminHttpServerOptions) {
    this.extraRoutes = [...(opts.extraRoutes ?? [])];
  }

  addRoute(handler: AdminRouteHandler): void {
    this.extraRoutes.push(handler);
  }

  getPort(): number {
    return this.boundPort;
  }

  getBaseUrl(): string {
    const host = this.opts.host ?? "127.0.0.1";
    return `http://${host}:${this.boundPort}`;
  }

  async start(): Promise<number> {
    if (this.server) return this.boundPort;

    const server = http.createServer((req, res) => {
      void this.handleRequest(req, res);
    });

    const host = this.opts.host ?? "127.0.0.1";
    const port = this.opts.port ?? 0;

    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, host, () => {
        server.off("error", reject);
        resolve();
      });
    });

    const addr = server.address();
    if (!addr || typeof addr === "string") {
      throw new Error("AdminHttpServer failed to bind port");
    }
    this.server = server;
    this.boundPort = addr.port;
    return this.boundPort;
  }

  async stop(): Promise<void> {
    for (const res of this.sseClients) {
      try {
        res.end();
      } catch {
        // Ignore
      }
    }
    this.sseClients.clear();
    if (!this.server) return;
    const srv = this.server;
    this.server = null;
    this.boundPort = 0;
    await new Promise<void>((resolve) => srv.close(() => resolve()));
  }

  private async handleRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    if (this.opts.corsOrigin) {
      res.setHeader("access-control-allow-origin", this.opts.corsOrigin);
      res.setHeader("access-control-allow-headers", "authorization, content-type");
      res.setHeader("access-control-allow-methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS");
      if (req.method === "OPTIONS") {
        res.writeHead(204);
        res.end();
        return;
      }
    }

    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    const method = (req.method ?? "GET").toUpperCase();
    const pathname = url.pathname;

    if (pathname === "/api/health" && method === "GET") {
      sendJson(res, 200, { ok: true, ts: Date.now() });
      return;
    }

    if (this.opts.authToken && !this.isAuthorized(req, url)) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }

    const ctx: AdminRouteContext = {
      method,
      pathname,
      url,
      req,
      res,
      readJson: () => readJsonBody(req),
      sendJson: (status, body) => sendJson(res, status, body),
    };

    try {
      // 1. Live SSE stream
      if (method === "GET" && pathname === "/api/events") {
        this.handleSse(req, res);
        return;
      }

      // 2. Runtime snapshot
      if (method === "GET" && pathname === "/api/snapshot") {
        sendJson(res, 200, this.opts.runtime.getSnapshot());
        return;
      }

      // 3. Recent results
      if (method === "GET" && pathname === "/api/results") {
        const limit = clampInt(url.searchParams.get("limit"), 50, 1, 200);
        sendJson(res, 200, { results: this.opts.runtime.observability.listRecentResults(limit) });
        return;
      }

      // 4. Trace events
      const traceMatch = pathname.match(/^\/api\/traces\/([^/]+)$/);
      if (method === "GET" && traceMatch) {
        const traceId = decodeURIComponent(traceMatch[1]!);
        sendJson(res, 200, {
          traceId,
          events: this.opts.runtime.observability.getTraceEvents(traceId),
        });
        return;
      }

      // 5. Persisted sessions & past ACP sessions
      if (method === "GET" && pathname === "/api/sessions") {
        const limit = clampInt(url.searchParams.get("limit"), 50, 1, 500);
        sendJson(res, 200, { sessions: this.opts.runtime.listSessions(limit) });
        return;
      }

      if (method === "GET" && pathname === "/api/sessions/past") {
        const workerId = url.searchParams.get("workerId") ?? "";
        if (!workerId) {
          sendJson(res, 400, { error: "workerId_required" });
          return;
        }
        const cwd = url.searchParams.get("cwd") ?? undefined;
        const sessions = await this.opts.runtime.listPastSessions(workerId, cwd);
        sendJson(res, 200, { workerId, sessions });
        return;
      }

      if (method === "POST" && pathname === "/api/sessions/attach") {
        const body = await readJsonBody(req);
        const sessionKey = String(body.sessionKey ?? "").trim();
        const agent = String(body.agent ?? "").trim();
        const acpSessionId = String(body.acpSessionId ?? "").trim();
        if (!sessionKey || !agent || !acpSessionId) {
          sendJson(res, 400, { error: "sessionKey_agent_acpSessionId_required" });
          return;
        }
        const record = this.opts.runtime.attachPastSession({
          sessionKey,
          agent,
          acpSessionId,
          revision: typeof body.revision === "string" ? body.revision : undefined,
          metadata:
            body.metadata && typeof body.metadata === "object" && !Array.isArray(body.metadata)
              ? (body.metadata as Record<string, unknown>)
              : undefined,
        });
        sendJson(res, 200, { session: record });
        return;
      }

      // 6. Break / cancel active turn
      const breakMatch = pathname.match(/^\/api\/turns\/([^/]+)\/break$/);
      if (method === "POST" && breakMatch) {
        const id = decodeURIComponent(breakMatch[1]!);
        const cancelled = this.opts.runtime.cancelTurn(id);
        sendJson(res, 200, { id, cancelled });
        return;
      }

      // 7. Pending permission approvals
      if (method === "GET" && pathname === "/api/permissions/pending") {
        sendJson(res, 200, {
          pendingIds: this.opts.permissionBroker?.listPendingIds() ?? [],
        });
        return;
      }

      const permMatch = pathname.match(/^\/api\/permissions\/([^/]+)\/respond$/);
      if (method === "POST" && permMatch) {
        const reqId = decodeURIComponent(permMatch[1]!);
        const body = await readJsonBody(req);
        const optionId = String(body.optionId ?? body.decision ?? "").trim();
        if (!optionId) {
          sendJson(res, 400, { error: "optionId_or_decision_required" });
          return;
        }
        const resolved = this.opts.permissionBroker?.resolveApproval(reqId, optionId) ?? false;
        sendJson(res, resolved ? 200 : 404, { requestId: reqId, resolved });
        return;
      }

      // 8. Human escalations (`ask_human`)
      if (method === "GET" && pathname === "/api/escalations") {
        sendJson(res, 200, {
          pending: this.opts.escalationBroker?.listPending() ?? [],
        });
        return;
      }

      const escMatch = pathname.match(/^\/api\/escalations\/([^/]+)\/respond$/);
      if (method === "POST" && escMatch) {
        const escalationId = decodeURIComponent(escMatch[1]!);
        const body = await readJsonBody(req);
        const resolved =
          this.opts.escalationBroker?.resolveEscalation(escalationId, {
            answer: typeof body.answer === "string" ? body.answer : undefined,
            chosenOptionId:
              typeof body.chosenOptionId === "string" ? body.chosenOptionId : undefined,
            respondedBy: typeof body.respondedBy === "string" ? body.respondedBy : "admin",
          }) ?? false;
        sendJson(res, resolved ? 200 : 404, { escalationId, resolved });
        return;
      }

      // 8b. Persisted Layer 1 Audit APIs (analytics, turns, transcripts, actions, tools, export)
      if (method === "GET" && pathname === "/api/audit/analytics") {
        const windowHours = clampInt(url.searchParams.get("windowHours"), 24, 1, 24 * 90);
        sendJson(res, 200, this.opts.runtime.audit.getAnalytics(windowHours * 3600_000));
        return;
      }

      if (method === "GET" && pathname === "/api/audit/turns") {
        const sinceMs = parseOptionalInt(url.searchParams.get("sinceMs"));
        const untilMs = parseOptionalInt(url.searchParams.get("untilMs"));
        const turns = this.opts.runtime.audit.listTurns({
          sessionKey: url.searchParams.get("sessionKey") ?? undefined,
          workerId: url.searchParams.get("workerId") ?? undefined,
          status: url.searchParams.get("status") ?? undefined,
          query: url.searchParams.get("q") ?? undefined,
          sinceMs,
          untilMs,
          limit: clampInt(url.searchParams.get("limit"), 50, 1, 500),
          offset: clampInt(url.searchParams.get("offset"), 0, 0, 100_000),
        });
        sendJson(res, 200, { turns });
        return;
      }

      const auditTurnMatch = pathname.match(/^\/api\/audit\/turns\/([^/]+)$/);
      if (method === "GET" && auditTurnMatch) {
        const traceId = decodeURIComponent(auditTurnMatch[1]!);
        const detail = this.opts.runtime.audit.getTurnDetail(traceId);
        sendJson(res, detail.turn ? 200 : 404, detail);
        return;
      }

      const transcriptMatch = pathname.match(/^\/api\/audit\/sessions\/([^/]+)\/transcript$/);
      if (method === "GET" && transcriptMatch) {
        const sessionKey = decodeURIComponent(transcriptMatch[1]!);
        const limit = clampInt(url.searchParams.get("limit"), 100, 1, 200);
        const turns = this.opts.runtime.audit.getSessionTranscript(sessionKey, limit);
        sendJson(res, 200, { sessionKey, turns });
        return;
      }

      if (method === "GET" && pathname === "/api/audit/actions") {
        const sinceMs = parseOptionalInt(url.searchParams.get("sinceMs"));
        const untilMs = parseOptionalInt(url.searchParams.get("untilMs"));
        const actions = this.opts.runtime.audit.listActions({
          category: url.searchParams.get("category") ?? undefined,
          action: url.searchParams.get("action") ?? undefined,
          outcome: url.searchParams.get("outcome") ?? undefined,
          traceId: url.searchParams.get("traceId") ?? undefined,
          sessionKey: url.searchParams.get("sessionKey") ?? undefined,
          query: url.searchParams.get("q") ?? undefined,
          sinceMs,
          untilMs,
          limit: clampInt(url.searchParams.get("limit"), 100, 1, 500),
          offset: clampInt(url.searchParams.get("offset"), 0, 0, 100_000),
        });
        sendJson(res, 200, { actions });
        return;
      }

      if (method === "GET" && pathname === "/api/audit/tools/stats") {
        const windowHours = clampInt(url.searchParams.get("windowHours"), 24 * 7, 1, 24 * 90);
        const sinceMs = Date.now() - windowHours * 3600_000;
        sendJson(res, 200, { stats: this.opts.runtime.audit.getToolStats(sinceMs) });
        return;
      }

      if (method === "GET" && pathname === "/api/audit/retrievals") {
        const sinceMs = parseOptionalInt(url.searchParams.get("sinceMs"));
        const retrievals = this.opts.runtime.audit.listRetrievals({
          traceId: url.searchParams.get("traceId") ?? undefined,
          sessionKey: url.searchParams.get("sessionKey") ?? undefined,
          mode: url.searchParams.get("mode") ?? undefined,
          sinceMs,
          limit: clampInt(url.searchParams.get("limit"), 100, 1, 500),
          offset: clampInt(url.searchParams.get("offset"), 0, 0, 100_000),
        });
        sendJson(res, 200, { retrievals });
        return;
      }

      if (method === "GET" && pathname === "/api/audit/export") {
        const table = url.searchParams.get("table") === "actions" ? "actions" : "turns";
        const format = url.searchParams.get("format") === "csv" ? "csv" : "jsonl";
        const sinceMs = parseOptionalInt(url.searchParams.get("sinceMs"));
        const query = url.searchParams.get("q") ?? undefined;
        const limit = clampInt(url.searchParams.get("limit"), 500, 1, 500);
        const content =
          table === "actions"
            ? this.opts.runtime.audit.exportActions(format, {
                category: url.searchParams.get("category") ?? undefined,
                outcome: url.searchParams.get("outcome") ?? undefined,
                query,
                sinceMs,
                limit,
              })
            : this.opts.runtime.audit.exportTurns(format, {
                workerId: url.searchParams.get("workerId") ?? undefined,
                status: url.searchParams.get("status") ?? undefined,
                query,
                sinceMs,
                limit,
              });
        const mime = format === "csv" ? "text/csv; charset=utf-8" : "application/x-ndjson; charset=utf-8";
        res.writeHead(200, {
          "content-type": mime,
          "content-disposition": `attachment; filename="audit-${table}.${format}"`,
          "content-length": Buffer.byteLength(content),
        });
        res.end(content);
        return;
      }

      // 9. Pluggable domain preset routes
      for (const route of this.extraRoutes) {
        const handled = await route(ctx);
        if (handled) return;
      }

      sendJson(res, 404, { error: "not_found" });
    } catch (err) {
      sendJson(res, 400, {
        error: err instanceof Error ? err.message : String(err),
      });
    }
  }

  private handleSse(req: IncomingMessage, res: ServerResponse): void {
    res.writeHead(200, {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
    });
    res.write(`event: connected\ndata: ${JSON.stringify({ ts: Date.now() })}\n\n`);
    this.sseClients.add(res);

    const unsubscribe = this.opts.runtime.observability.subscribe((ev) => {
      try {
        res.write(`event: ${ev.kind}\ndata: ${JSON.stringify(ev)}\n\n`);
      } catch {
        // Ignore broken pipe; close handler cleans up
      }
    });

    const keepalive = setInterval(() => {
      try {
        res.write(`: keepalive ${Date.now()}\n\n`);
      } catch {
        // Ignore
      }
    }, 20_000);
    keepalive.unref();

    const cleanup = () => {
      clearInterval(keepalive);
      unsubscribe();
      this.sseClients.delete(res);
    };
    req.once("close", cleanup);
    res.once("close", cleanup);
  }

  private isAuthorized(req: IncomingMessage, url: URL): boolean {
    const expected = this.opts.authToken;
    if (!expected) return true;
    const header = req.headers.authorization;
    let provided = "";
    if (header && header.startsWith("Bearer ")) {
      provided = header.slice("Bearer ".length);
    } else {
      provided = url.searchParams.get("token") ?? "";
    }
    const a = Buffer.from(provided, "utf8");
    const b = Buffer.from(expected, "utf8");
    return a.length === b.length && timingSafeEqual(a, b);
  }
}

function clampInt(raw: string | null, fallback: number, min: number, max: number): number {
  const n = raw ? Number.parseInt(raw, 10) : Number.NaN;
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, n));
}

function parseOptionalInt(raw: string | null): number | undefined {
  if (!raw) return undefined;
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) ? n : undefined;
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(payload),
  });
  res.end(payload);
}

async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total > 2 * 1024 * 1024) {
      throw new Error("request_body_too_large");
    }
    chunks.push(buf);
  }
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  const parsed = JSON.parse(raw);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("json_object_required");
  }
  return parsed as Record<string, unknown>;
}
