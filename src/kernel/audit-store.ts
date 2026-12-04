import type { DatabaseSync } from "node:sqlite";
import type { RetrievalCandidateTrace, RetrievalFunnelRecord } from "./types.js";

export interface AuditTurnRecord {
  traceId: string;
  sessionKey: string;
  sessionUuid: string;
  workerId: string;
  lane: string;
  status: string;
  inputText: string;
  assistantText: string;
  routeStrategy?: string;
  routeReason?: string;
  error?: string;
  startedAtMs: number;
  endedAtMs: number;
  durationMs: number;
  toolCallCount: number;
  failedToolCount: number;
  metadata: Record<string, unknown>;
}

export interface AuditTurnEventRecord {
  id: number;
  traceId: string;
  sessionKey: string;
  tsMs: number;
  kind: string;
  title: string;
  durationMs?: number;
  isError: boolean;
  payload: Record<string, unknown>;
}

export interface AuditActionRecord {
  id: number;
  tsMs: number;
  traceId?: string;
  sessionKey?: string;
  category: string;
  action: string;
  actorId?: string;
  actorName?: string;
  target?: string;
  outcome: "ok" | "denied" | "error" | "pending";
  summary: string;
  details: Record<string, unknown>;
}

export interface AuditToolStat {
  toolName: string;
  totalCalls: number;
  errorCalls: number;
  avgDurationMs: number;
  lastCalledMs: number;
}

export interface AuditAnalytics {
  windowStartMs: number;
  windowEndMs: number;
  totalTurns: number;
  turnsByStatus: Record<string, number>;
  turnsByWorker: Record<string, number>;
  totalToolCalls: number;
  failedToolCalls: number;
  totalActions: number;
  actionsByCategory: Record<string, number>;
  actionsByOutcome: Record<string, number>;
  topTools: AuditToolStat[];
}

const SECRET_KEY_RE =
  /token|secret|password|passwd|cookie|authorization|api[_-]?key|credential|private[_-]?key|session[_-]?id/i;
const BEARER_VALUE_RE = /\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{8,}/gi;

/**
 * Recursively redacts credentials/secrets before writing audit logs to SQLite or returning over Admin API.
 */
export function redactSecrets<T>(value: T, depth = 0): T {
  if (depth > 8 || value === null || value === undefined) return value;
  if (typeof value === "string") {
    const cleaned = value.replace(BEARER_VALUE_RE, "$1 [REDACTED]");
    return (cleaned.length > 8_000 ? `${cleaned.slice(0, 8_000)}…[truncated]` : cleaned) as T;
  }
  if (Array.isArray(value)) {
    return value.slice(0, 100).map((item) => redactSecrets(item, depth + 1)) as T;
  }
  if (typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (SECRET_KEY_RE.test(k) && k !== "acpSessionId" && k !== "sessionId") {
        out[k] = "[REDACTED]";
      } else {
        out[k] = redactSecrets(v, depth + 1);
      }
    }
    return out as T;
  }
  return value;
}

export function formatCsvRow(values: unknown[]): string {
  return values
    .map((v) => {
      const s = v === null || v === undefined ? "" : typeof v === "string" ? v : JSON.stringify(v);
      return /[",\r\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
    })
    .join(",");
}

/**
 * Scenario-agnostic persisted Audit Store co-located inside `KernelStore`'s SQLite WAL DB:
 * - `audit_turns`: full turn input, assistant output, worker, route decision, duration, tool counts
 * - `audit_turn_events`: full chronological timeline per trace (MCP calls, ACP tool calls, routing, delegation, approvals)
 * - `audit_actions`: high-value side-effect & sensitive action ledger
 */
export class AuditStore {
  constructor(private readonly db: DatabaseSync) {
    this.initSchema();
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS audit_turns (
        trace_id TEXT PRIMARY KEY,
        session_key TEXT NOT NULL,
        session_uuid TEXT NOT NULL,
        worker_id TEXT NOT NULL,
        lane TEXT NOT NULL,
        status TEXT NOT NULL,
        input_text TEXT NOT NULL DEFAULT '',
        assistant_text TEXT NOT NULL DEFAULT '',
        route_strategy TEXT,
        route_reason TEXT,
        error TEXT,
        started_at_ms INTEGER NOT NULL,
        ended_at_ms INTEGER NOT NULL,
        duration_ms INTEGER NOT NULL DEFAULT 0,
        tool_call_count INTEGER NOT NULL DEFAULT 0,
        failed_tool_count INTEGER NOT NULL DEFAULT 0,
        metadata_json TEXT NOT NULL DEFAULT '{}'
      );
      CREATE INDEX IF NOT EXISTS idx_audit_turns_started ON audit_turns(started_at_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_audit_turns_session ON audit_turns(session_key, started_at_ms ASC);
      CREATE INDEX IF NOT EXISTS idx_audit_turns_worker ON audit_turns(worker_id, started_at_ms DESC);

      CREATE TABLE IF NOT EXISTS audit_turn_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        trace_id TEXT NOT NULL,
        session_key TEXT NOT NULL DEFAULT '',
        ts_ms INTEGER NOT NULL,
        kind TEXT NOT NULL,
        title TEXT NOT NULL DEFAULT '',
        duration_ms INTEGER,
        is_error INTEGER NOT NULL DEFAULT 0,
        payload_json TEXT NOT NULL DEFAULT '{}'
      );
      CREATE INDEX IF NOT EXISTS idx_audit_events_trace ON audit_turn_events(trace_id, id ASC);
      CREATE INDEX IF NOT EXISTS idx_audit_events_kind_ts ON audit_turn_events(kind, ts_ms DESC);

      CREATE TABLE IF NOT EXISTS audit_actions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts_ms INTEGER NOT NULL,
        trace_id TEXT,
        session_key TEXT,
        category TEXT NOT NULL,
        action TEXT NOT NULL,
        actor_id TEXT,
        actor_name TEXT,
        target TEXT,
        outcome TEXT NOT NULL DEFAULT 'ok',
        summary TEXT NOT NULL DEFAULT '',
        details_json TEXT NOT NULL DEFAULT '{}'
      );
      CREATE INDEX IF NOT EXISTS idx_audit_actions_ts ON audit_actions(ts_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_audit_actions_cat ON audit_actions(category, ts_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_audit_actions_trace ON audit_actions(trace_id);

      CREATE TABLE IF NOT EXISTS audit_retrievals (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        trace_id TEXT,
        session_key TEXT,
        ts_ms INTEGER NOT NULL,
        mode TEXT NOT NULL,
        query TEXT NOT NULL DEFAULT '',
        allowed_scopes_json TEXT NOT NULL DEFAULT '[]',
        candidate_count INTEGER NOT NULL DEFAULT 0,
        selected_ids_json TEXT NOT NULL DEFAULT '[]',
        dropped_ids_json TEXT NOT NULL DEFAULT '[]',
        candidates_json TEXT NOT NULL DEFAULT '[]',
        duration_ms INTEGER NOT NULL DEFAULT 0,
        fallback_used INTEGER NOT NULL DEFAULT 0,
        provider TEXT,
        metadata_json TEXT NOT NULL DEFAULT '{}'
      );
      CREATE INDEX IF NOT EXISTS idx_audit_retrievals_trace ON audit_retrievals(trace_id, id ASC);
      CREATE INDEX IF NOT EXISTS idx_audit_retrievals_session ON audit_retrievals(session_key, ts_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_audit_retrievals_ts ON audit_retrievals(ts_ms DESC);
    `);
  }

  upsertTurn(record: AuditTurnRecord): void {
    const safeMeta = redactSecrets(record.metadata ?? {});
    const safeInput = redactSecrets(record.inputText ?? "");
    const safeOutput = redactSecrets(record.assistantText ?? "");
    this.db
      .prepare(
        `
        INSERT INTO audit_turns (
          trace_id, session_key, session_uuid, worker_id, lane, status,
          input_text, assistant_text, route_strategy, route_reason, error,
          started_at_ms, ended_at_ms, duration_ms, tool_call_count, failed_tool_count, metadata_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(trace_id) DO UPDATE SET
          worker_id = excluded.worker_id,
          status = excluded.status,
          input_text = CASE WHEN excluded.input_text != '' THEN excluded.input_text ELSE audit_turns.input_text END,
          assistant_text = CASE WHEN excluded.assistant_text != '' THEN excluded.assistant_text ELSE audit_turns.assistant_text END,
          route_strategy = COALESCE(excluded.route_strategy, audit_turns.route_strategy),
          route_reason = COALESCE(excluded.route_reason, audit_turns.route_reason),
          error = excluded.error,
          ended_at_ms = excluded.ended_at_ms,
          duration_ms = excluded.duration_ms,
          tool_call_count = MAX(audit_turns.tool_call_count, excluded.tool_call_count),
          failed_tool_count = MAX(audit_turns.failed_tool_count, excluded.failed_tool_count),
          metadata_json = excluded.metadata_json
        `
      )
      .run(
        record.traceId,
        record.sessionKey,
        record.sessionUuid,
        record.workerId,
        record.lane,
        record.status,
        safeInput,
        safeOutput,
        record.routeStrategy ?? null,
        record.routeReason ?? null,
        record.error ? redactSecrets(record.error) : null,
        record.startedAtMs,
        record.endedAtMs,
        record.durationMs,
        record.toolCallCount,
        record.failedToolCount,
        JSON.stringify(safeMeta)
      );
  }

  recordTurnEvent(input: {
    traceId: string;
    sessionKey?: string;
    tsMs?: number;
    kind: string;
    title: string;
    durationMs?: number;
    isError?: boolean;
    payload?: Record<string, unknown>;
  }): number {
    const safePayload = redactSecrets(input.payload ?? {});
    const res = this.db
      .prepare(
        `
        INSERT INTO audit_turn_events (trace_id, session_key, ts_ms, kind, title, duration_ms, is_error, payload_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        `
      )
      .run(
        input.traceId,
        input.sessionKey ?? "",
        input.tsMs ?? Date.now(),
        input.kind,
        redactSecrets(input.title),
        input.durationMs ?? null,
        input.isError ? 1 : 0,
        JSON.stringify(safePayload)
      );

    if (input.kind === "mcp_tool_call") {
      this.db
        .prepare(
          `
          UPDATE audit_turns
          SET tool_call_count = tool_call_count + 1,
              failed_tool_count = failed_tool_count + ?
          WHERE trace_id = ?
          `
        )
        .run(input.isError ? 1 : 0, input.traceId);
    }

    return Number(res.lastInsertRowid);
  }

  recordAction(input: {
    tsMs?: number;
    traceId?: string;
    sessionKey?: string;
    category: string;
    action: string;
    actorId?: string;
    actorName?: string;
    target?: string;
    outcome?: AuditActionRecord["outcome"];
    summary: string;
    details?: Record<string, unknown>;
  }): number {
    const safeDetails = redactSecrets(input.details ?? {});
    const res = this.db
      .prepare(
        `
        INSERT INTO audit_actions (
          ts_ms, trace_id, session_key, category, action,
          actor_id, actor_name, target, outcome, summary, details_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `
      )
      .run(
        input.tsMs ?? Date.now(),
        input.traceId ?? null,
        input.sessionKey ?? null,
        input.category,
        input.action,
        input.actorId ?? null,
        input.actorName ?? null,
        input.target ?? null,
        input.outcome ?? "ok",
        redactSecrets(input.summary),
        JSON.stringify(safeDetails)
      );
    return Number(res.lastInsertRowid);
  }

  recordRetrieval(record: Omit<RetrievalFunnelRecord, "id">): number {
    const safeQuery = redactSecrets(record.query ?? "");
    const safeCandidates = redactSecrets(record.candidates ?? []);
    const safeMeta = redactSecrets(record.metadata ?? {});
    const res = this.db
      .prepare(
        `
        INSERT INTO audit_retrievals (
          trace_id, session_key, ts_ms, mode, query, allowed_scopes_json,
          candidate_count, selected_ids_json, dropped_ids_json, candidates_json,
          duration_ms, fallback_used, provider, metadata_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `
      )
      .run(
        record.traceId ?? null,
        record.sessionKey ?? null,
        record.tsMs ?? Date.now(),
        record.mode,
        safeQuery,
        JSON.stringify(record.allowedScopes ?? []),
        record.candidateCount ?? (record.candidates?.length ?? 0),
        JSON.stringify(record.selectedIds ?? []),
        JSON.stringify(record.droppedIds ?? []),
        JSON.stringify(safeCandidates),
        record.durationMs ?? 0,
        record.fallbackUsed ? 1 : 0,
        record.provider ?? null,
        JSON.stringify(safeMeta)
      );
    return Number(res.lastInsertRowid);
  }

  listRetrievals(filter: {
    traceId?: string;
    sessionKey?: string;
    mode?: string;
    sinceMs?: number;
    limit?: number;
    offset?: number;
  } = {}): RetrievalFunnelRecord[] {
    const clauses: string[] = [];
    const params: (string | number)[] = [];
    if (filter.traceId) {
      clauses.push("trace_id = ?");
      params.push(filter.traceId);
    }
    if (filter.sessionKey) {
      clauses.push("session_key = ?");
      params.push(filter.sessionKey);
    }
    if (filter.mode) {
      clauses.push("mode = ?");
      params.push(filter.mode);
    }
    if (filter.sinceMs !== undefined) {
      clauses.push("ts_ms >= ?");
      params.push(filter.sinceMs);
    }
    const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const offset = Math.max(0, filter.offset ?? 0);

    const rows = this.db
      .prepare(
        `
        SELECT * FROM audit_retrievals
        ${whereSql}
        ORDER BY ts_ms DESC, id DESC
        LIMIT ? OFFSET ?
        `
      )
      .all(...params, limit, offset) as Array<Record<string, unknown>>;

    return rows.map(rowToRetrieval);
  }

  listTurns(filter: {
    sessionKey?: string;
    workerId?: string;
    status?: string;
    query?: string;
    sinceMs?: number;
    untilMs?: number;
    limit?: number;
    offset?: number;
  } = {}): AuditTurnRecord[] {
    const clauses: string[] = [];
    const params: (string | number)[] = [];

    if (filter.sessionKey) {
      clauses.push("session_key = ?");
      params.push(filter.sessionKey);
    }
    if (filter.workerId) {
      clauses.push("worker_id = ?");
      params.push(filter.workerId);
    }
    if (filter.status) {
      clauses.push("status = ?");
      params.push(filter.status);
    }
    if (filter.sinceMs !== undefined) {
      clauses.push("started_at_ms >= ?");
      params.push(filter.sinceMs);
    }
    if (filter.untilMs !== undefined) {
      clauses.push("started_at_ms <= ?");
      params.push(filter.untilMs);
    }
    if (filter.query && filter.query.trim()) {
      const like = `%${filter.query.trim()}%`;
      clauses.push(
        "(input_text LIKE ? OR assistant_text LIKE ? OR session_key LIKE ? OR trace_id LIKE ? OR metadata_json LIKE ?)"
      );
      params.push(like, like, like, like, like);
    }

    const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const limit = Math.max(1, Math.min(500, filter.limit ?? 50));
    const offset = Math.max(0, filter.offset ?? 0);

    const rows = this.db
      .prepare(
        `
        SELECT * FROM audit_turns
        ${whereSql}
        ORDER BY started_at_ms DESC
        LIMIT ? OFFSET ?
        `
      )
      .all(...params, limit, offset) as Array<Record<string, unknown>>;

    return rows.map(rowToTurn);
  }

  getTurnDetail(traceId: string): {
    turn: AuditTurnRecord | null;
    events: AuditTurnEventRecord[];
    actions: AuditActionRecord[];
    retrievals: RetrievalFunnelRecord[];
  } {
    const turnRow = this.db
      .prepare("SELECT * FROM audit_turns WHERE trace_id = ?")
      .get(traceId) as Record<string, unknown> | undefined;

    const eventRows = this.db
      .prepare("SELECT * FROM audit_turn_events WHERE trace_id = ? ORDER BY id ASC")
      .all(traceId) as Array<Record<string, unknown>>;

    const actionRows = this.db
      .prepare("SELECT * FROM audit_actions WHERE trace_id = ? ORDER BY id ASC")
      .all(traceId) as Array<Record<string, unknown>>;

    const retrievalRows = this.db
      .prepare("SELECT * FROM audit_retrievals WHERE trace_id = ? ORDER BY id ASC")
      .all(traceId) as Array<Record<string, unknown>>;

    return {
      turn: turnRow ? rowToTurn(turnRow) : null,
      events: eventRows.map(rowToEvent),
      actions: actionRows.map(rowToAction),
      retrievals: retrievalRows.map(rowToRetrieval),
    };
  }

  getSessionTranscript(
    sessionKey: string,
    limit = 100
  ): Array<{
    turn: AuditTurnRecord;
    events: AuditTurnEventRecord[];
    actions: AuditActionRecord[];
  }> {
    const cap = Math.max(1, Math.min(200, limit));
    const rows = this.db
      .prepare(
        `
        SELECT * FROM (
          SELECT * FROM audit_turns WHERE session_key = ? ORDER BY started_at_ms DESC LIMIT ?
        ) ORDER BY started_at_ms ASC
        `
      )
      .all(sessionKey, cap) as Array<Record<string, unknown>>;

    return rows.map((r) => {
      const turn = rowToTurn(r);
      const events = (
        this.db
          .prepare("SELECT * FROM audit_turn_events WHERE trace_id = ? ORDER BY id ASC")
          .all(turn.traceId) as Array<Record<string, unknown>>
      ).map(rowToEvent);
      const actions = (
        this.db
          .prepare("SELECT * FROM audit_actions WHERE trace_id = ? ORDER BY id ASC")
          .all(turn.traceId) as Array<Record<string, unknown>>
      ).map(rowToAction);
      return { turn, events, actions };
    });
  }

  listActions(filter: {
    category?: string;
    action?: string;
    outcome?: string;
    traceId?: string;
    sessionKey?: string;
    query?: string;
    sinceMs?: number;
    untilMs?: number;
    limit?: number;
    offset?: number;
  } = {}): AuditActionRecord[] {
    const clauses: string[] = [];
    const params: (string | number)[] = [];

    if (filter.category) {
      clauses.push("category = ?");
      params.push(filter.category);
    }
    if (filter.action) {
      clauses.push("action = ?");
      params.push(filter.action);
    }
    if (filter.outcome) {
      clauses.push("outcome = ?");
      params.push(filter.outcome);
    }
    if (filter.traceId) {
      clauses.push("trace_id = ?");
      params.push(filter.traceId);
    }
    if (filter.sessionKey) {
      clauses.push("session_key = ?");
      params.push(filter.sessionKey);
    }
    if (filter.sinceMs !== undefined) {
      clauses.push("ts_ms >= ?");
      params.push(filter.sinceMs);
    }
    if (filter.untilMs !== undefined) {
      clauses.push("ts_ms <= ?");
      params.push(filter.untilMs);
    }
    if (filter.query && filter.query.trim()) {
      const like = `%${filter.query.trim()}%`;
      clauses.push(
        "(summary LIKE ? OR target LIKE ? OR actor_name LIKE ? OR action LIKE ? OR details_json LIKE ?)"
      );
      params.push(like, like, like, like, like);
    }

    const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const offset = Math.max(0, filter.offset ?? 0);

    const rows = this.db
      .prepare(
        `
        SELECT * FROM audit_actions
        ${whereSql}
        ORDER BY ts_ms DESC, id DESC
        LIMIT ? OFFSET ?
        `
      )
      .all(...params, limit, offset) as Array<Record<string, unknown>>;

    return rows.map(rowToAction);
  }

  getToolStats(sinceMs = 0): AuditToolStat[] {
    const rows = this.db
      .prepare(
        `
        SELECT
          title AS tool_name,
          COUNT(*) AS total_calls,
          SUM(is_error) AS error_calls,
          ROUND(AVG(COALESCE(duration_ms, 0))) AS avg_duration_ms,
          MAX(ts_ms) AS last_called_ms
        FROM audit_turn_events
        WHERE kind IN ('mcp_tool_call', 'tool_call') AND ts_ms >= ?
        GROUP BY title
        ORDER BY total_calls DESC, last_called_ms DESC
        LIMIT 100
        `
      )
      .all(sinceMs) as Array<Record<string, unknown>>;

    return rows.map((r) => ({
      toolName: String(r.tool_name ?? ""),
      totalCalls: Number(r.total_calls ?? 0),
      errorCalls: Number(r.error_calls ?? 0),
      avgDurationMs: Number(r.avg_duration_ms ?? 0),
      lastCalledMs: Number(r.last_called_ms ?? 0),
    }));
  }

  getAnalytics(windowMs = 24 * 60 * 60 * 1000): AuditAnalytics {
    const now = Date.now();
    const since = Math.max(0, now - windowMs);

    const turnStatusRows = this.db
      .prepare(
        `SELECT status, COUNT(*) AS cnt FROM audit_turns WHERE started_at_ms >= ? GROUP BY status`
      )
      .all(since) as Array<Record<string, unknown>>;
    const turnsByStatus: Record<string, number> = {};
    let totalTurns = 0;
    for (const r of turnStatusRows) {
      const cnt = Number(r.cnt ?? 0);
      turnsByStatus[String(r.status)] = cnt;
      totalTurns += cnt;
    }

    const turnWorkerRows = this.db
      .prepare(
        `SELECT worker_id, COUNT(*) AS cnt FROM audit_turns WHERE started_at_ms >= ? GROUP BY worker_id`
      )
      .all(since) as Array<Record<string, unknown>>;
    const turnsByWorker: Record<string, number> = {};
    for (const r of turnWorkerRows) {
      turnsByWorker[String(r.worker_id)] = Number(r.cnt ?? 0);
    }

    const toolAgg = this.db
      .prepare(
        `
        SELECT COUNT(*) AS total, COALESCE(SUM(is_error), 0) AS errs
        FROM audit_turn_events
        WHERE kind IN ('mcp_tool_call', 'tool_call') AND ts_ms >= ?
        `
      )
      .get(since) as Record<string, unknown> | undefined;

    const actionCatRows = this.db
      .prepare(
        `SELECT category, COUNT(*) AS cnt FROM audit_actions WHERE ts_ms >= ? GROUP BY category`
      )
      .all(since) as Array<Record<string, unknown>>;
    const actionsByCategory: Record<string, number> = {};
    let totalActions = 0;
    for (const r of actionCatRows) {
      const cnt = Number(r.cnt ?? 0);
      actionsByCategory[String(r.category)] = cnt;
      totalActions += cnt;
    }

    const actionOutRows = this.db
      .prepare(
        `SELECT outcome, COUNT(*) AS cnt FROM audit_actions WHERE ts_ms >= ? GROUP BY outcome`
      )
      .all(since) as Array<Record<string, unknown>>;
    const actionsByOutcome: Record<string, number> = {};
    for (const r of actionOutRows) {
      actionsByOutcome[String(r.outcome)] = Number(r.cnt ?? 0);
    }

    return {
      windowStartMs: since,
      windowEndMs: now,
      totalTurns,
      turnsByStatus,
      turnsByWorker,
      totalToolCalls: Number(toolAgg?.total ?? 0),
      failedToolCalls: Number(toolAgg?.errs ?? 0),
      totalActions,
      actionsByCategory,
      actionsByOutcome,
      topTools: this.getToolStats(since).slice(0, 12),
    };
  }

  exportTurns(
    format: "jsonl" | "csv",
    filter: Parameters<AuditStore["listTurns"]>[0] = {}
  ): string {
    const rows = this.listTurns({ ...filter, limit: filter.limit ?? 500 });
    if (format === "jsonl") {
      return rows.map((r) => JSON.stringify(r)).join("\n") + (rows.length ? "\n" : "");
    }
    const header = [
      "traceId",
      "startedAt",
      "durationMs",
      "workerId",
      "lane",
      "status",
      "toolCallCount",
      "failedToolCount",
      "sessionKey",
      "inputText",
      "assistantText",
      "error",
    ];
    const lines = [formatCsvRow(header)];
    for (const r of rows) {
      lines.push(
        formatCsvRow([
          r.traceId,
          new Date(r.startedAtMs).toISOString(),
          r.durationMs,
          r.workerId,
          r.lane,
          r.status,
          r.toolCallCount,
          r.failedToolCount,
          r.sessionKey,
          r.inputText,
          r.assistantText,
          r.error ?? "",
        ])
      );
    }
    return lines.join("\n") + "\n";
  }

  exportActions(
    format: "jsonl" | "csv",
    filter: Parameters<AuditStore["listActions"]>[0] = {}
  ): string {
    const rows = this.listActions({ ...filter, limit: filter.limit ?? 500 });
    if (format === "jsonl") {
      return rows.map((r) => JSON.stringify(r)).join("\n") + (rows.length ? "\n" : "");
    }
    const header = [
      "id",
      "timestamp",
      "category",
      "action",
      "outcome",
      "actorId",
      "actorName",
      "target",
      "traceId",
      "summary",
      "details",
    ];
    const lines = [formatCsvRow(header)];
    for (const r of rows) {
      lines.push(
        formatCsvRow([
          r.id,
          new Date(r.tsMs).toISOString(),
          r.category,
          r.action,
          r.outcome,
          r.actorId ?? "",
          r.actorName ?? "",
          r.target ?? "",
          r.traceId ?? "",
          r.summary,
          JSON.stringify(r.details),
        ])
      );
    }
    return lines.join("\n") + "\n";
  }
}

function safeParseObject(raw: unknown): Record<string, unknown> {
  if (typeof raw !== "string" || !raw) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

function rowToTurn(r: Record<string, unknown>): AuditTurnRecord {
  return {
    traceId: String(r.trace_id ?? ""),
    sessionKey: String(r.session_key ?? ""),
    sessionUuid: String(r.session_uuid ?? ""),
    workerId: String(r.worker_id ?? ""),
    lane: String(r.lane ?? ""),
    status: String(r.status ?? ""),
    inputText: String(r.input_text ?? ""),
    assistantText: String(r.assistant_text ?? ""),
    routeStrategy: r.route_strategy ? String(r.route_strategy) : undefined,
    routeReason: r.route_reason ? String(r.route_reason) : undefined,
    error: r.error ? String(r.error) : undefined,
    startedAtMs: Number(r.started_at_ms ?? 0),
    endedAtMs: Number(r.ended_at_ms ?? 0),
    durationMs: Number(r.duration_ms ?? 0),
    toolCallCount: Number(r.tool_call_count ?? 0),
    failedToolCount: Number(r.failed_tool_count ?? 0),
    metadata: safeParseObject(r.metadata_json),
  };
}

function rowToEvent(r: Record<string, unknown>): AuditTurnEventRecord {
  return {
    id: Number(r.id ?? 0),
    traceId: String(r.trace_id ?? ""),
    sessionKey: String(r.session_key ?? ""),
    tsMs: Number(r.ts_ms ?? 0),
    kind: String(r.kind ?? ""),
    title: String(r.title ?? ""),
    durationMs: r.duration_ms !== null && r.duration_ms !== undefined ? Number(r.duration_ms) : undefined,
    isError: Number(r.is_error ?? 0) === 1,
    payload: safeParseObject(r.payload_json),
  };
}

function rowToAction(r: Record<string, unknown>): AuditActionRecord {
  const rawOutcome = String(r.outcome ?? "ok");
  const outcome: AuditActionRecord["outcome"] =
    rawOutcome === "denied" || rawOutcome === "error" || rawOutcome === "pending" ? rawOutcome : "ok";
  return {
    id: Number(r.id ?? 0),
    tsMs: Number(r.ts_ms ?? 0),
    traceId: r.trace_id ? String(r.trace_id) : undefined,
    sessionKey: r.session_key ? String(r.session_key) : undefined,
    category: String(r.category ?? ""),
    action: String(r.action ?? ""),
    actorId: r.actor_id ? String(r.actor_id) : undefined,
    actorName: r.actor_name ? String(r.actor_name) : undefined,
    target: r.target ? String(r.target) : undefined,
    outcome,
    summary: String(r.summary ?? ""),
    details: safeParseObject(r.details_json),
  };
}

function safeParseArray<T>(raw: unknown): T[] {
  if (typeof raw !== "string" || !raw) return [];
  try {
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? (parsed as T[]) : [];
  } catch {
    return [];
  }
}

function rowToRetrieval(r: Record<string, unknown>): RetrievalFunnelRecord {
  return {
    id: Number(r.id ?? 0),
    traceId: r.trace_id ? String(r.trace_id) : undefined,
    sessionKey: r.session_key ? String(r.session_key) : undefined,
    tsMs: Number(r.ts_ms ?? 0),
    mode: String(r.mode ?? ""),
    query: String(r.query ?? ""),
    allowedScopes: safeParseArray<string>(r.allowed_scopes_json),
    candidateCount: Number(r.candidate_count ?? 0),
    selectedIds: safeParseArray<string>(r.selected_ids_json),
    droppedIds: safeParseArray<{ id: string; reason: string }>(r.dropped_ids_json),
    candidates: safeParseArray<RetrievalCandidateTrace>(r.candidates_json),
    durationMs: Number(r.duration_ms ?? 0),
    fallbackUsed: Number(r.fallback_used ?? 0) === 1,
    provider: r.provider ? String(r.provider) : undefined,
    metadata: safeParseObject(r.metadata_json),
  };
}
