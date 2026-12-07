import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import {
  assertValidRing,
  buildRingWhereClause,
  type AccessScope,
  type VisibilityRing,
} from "./security.js";

// -------------------- Block 3A: Work Task Store (2 tables: tasks + task_tombstones) --------------------

export type TaskStatus =
  | "open"
  | "in_progress"
  | "waiting_external"
  | "waiting_inbox"
  | "done"
  | "cancelled";

export type TaskPriority = "p0" | "p1" | "p2" | "p3";
export type TaskExecutor = "human" | "agent";

export interface TaskRunEntry {
  tsMs: number;
  event: string;
  strategy?: string;
  detail: string;
}

/**
 * Clean real-work Task record (explicit requirements / issues ONLY — never polluted
 * with lightweight agent approval/intervention clicks).
 */
export interface TaskRecord {
  id: string;
  title: string;
  detail: string;
  /** Open-ended work category (e.g. "knowledge_bug", "prd_review", "ops", "general"). */
  category: string;
  status: TaskStatus;
  priority: TaskPriority;
  executor: TaskExecutor;
  strategy?: string;
  project?: string;
  chatId?: string;
  /** Bound origin thread identifier (e.g. "chat_123:om_root") for real-time thread wakeup. */
  threadRef?: string;
  sourceRef?: string;
  dedupeKey?: string;
  ring: VisibilityRing;
  dueAtMs?: number;
  /** Flexible execution outputs: investigation notes, MR URL, handoff findings, etc. */
  artifacts: Record<string, unknown>;
  runLog: TaskRunEntry[];
  createdAtMs: number;
  updatedAtMs: number;
  closedAtMs?: number;
}

export interface CreateTaskInput {
  id?: string;
  title: string;
  detail?: string;
  category?: string;
  status?: TaskStatus;
  priority?: TaskPriority;
  executor?: TaskExecutor;
  strategy?: string;
  project?: string;
  chatId?: string;
  threadRef?: string;
  sourceRef?: string;
  dedupeKey?: string;
  ring: VisibilityRing;
  dueAtMs?: number;
  artifacts?: Record<string, unknown>;
  /** Must be true to reopen a tombstoned dedupeKey/sourceRef. */
  forceReopen?: boolean;
}

export class TaskStore {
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
      CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        detail TEXT NOT NULL DEFAULT '',
        category TEXT NOT NULL DEFAULT 'general',
        status TEXT NOT NULL DEFAULT 'open',
        priority TEXT NOT NULL DEFAULT 'p2',
        executor TEXT NOT NULL DEFAULT 'human',
        strategy TEXT,
        project TEXT,
        chat_id TEXT,
        thread_ref TEXT,
        source_ref TEXT,
        dedupe_key TEXT,
        ring TEXT NOT NULL,
        due_at_ms INTEGER,
        artifacts_json TEXT NOT NULL DEFAULT '{}',
        run_log_json TEXT NOT NULL DEFAULT '[]',
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        closed_at_ms INTEGER
      );
      CREATE INDEX IF NOT EXISTS idx_tasks_ring_status ON tasks(ring, status);
      CREATE INDEX IF NOT EXISTS idx_tasks_thread ON tasks(thread_ref);
      CREATE INDEX IF NOT EXISTS idx_tasks_dedupe ON tasks(dedupe_key);

      CREATE TABLE IF NOT EXISTS task_tombstones (
        tombstone_key TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        task_id TEXT,
        reason TEXT,
        created_at_ms INTEGER NOT NULL
      );
    `);
  }

  /**
   * Marks a source message/thread as explicitly triaged as NOT a task
   * (e.g. redirected to another owner), so passive background extractors skip it.
   */
  markSourceIgnored(sourceRef: string, reason: string): void {
    if (!sourceRef.trim()) return;
    this.writeTombstone(`source:${sourceRef.trim()}`, "triaged_ignored", undefined, reason);
  }

  isSourceIgnored(sourceRef: string): boolean {
    if (!sourceRef.trim()) return false;
    const row = this.db
      .prepare("SELECT tombstone_key FROM task_tombstones WHERE tombstone_key = ?")
      .get(`source:${sourceRef.trim()}`) as { tombstone_key?: string } | undefined;
    return Boolean(row?.tombstone_key);
  }

  upsert(input: CreateTaskInput): { task: TaskRecord | null; skippedReason?: string } {
    assertValidRing(input.ring);

    const dedupeKey = input.dedupeKey?.trim() || undefined;
    const sourceRef = input.sourceRef?.trim() || undefined;

    if (!input.forceReopen) {
      if (sourceRef && this.isSourceIgnored(sourceRef)) {
        return { task: null, skippedReason: "triaged_ignored" };
      }
      if (dedupeKey && this.hasTombstone(`dedupe:${dedupeKey}`)) {
        return { task: null, skippedReason: "tombstoned" };
      }
    } else if (dedupeKey) {
      this.db.prepare("DELETE FROM task_tombstones WHERE tombstone_key = ?").run(`dedupe:${dedupeKey}`);
    }

    const now = Date.now();
    let id = input.id;
    if (!id && dedupeKey) {
      const existing = this.db
        .prepare("SELECT id FROM tasks WHERE dedupe_key = ? LIMIT 1")
        .get(dedupeKey) as { id?: string } | undefined;
      if (existing?.id) id = existing.id;
    }
    id = id ?? `tsk_${randomUUID().slice(0, 12)}`;

    const status = input.status ?? "open";
    const closedAtMs = status === "done" || status === "cancelled" ? now : null;

    this.db
      .prepare(
        `
        INSERT INTO tasks (
          id, title, detail, category, status, priority, executor, strategy, project,
          chat_id, thread_ref, source_ref, dedupe_key, ring, due_at_ms,
          artifacts_json, run_log_json, created_at_ms, updated_at_ms, closed_at_ms
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          title = excluded.title,
          detail = CASE WHEN excluded.detail != '' THEN excluded.detail ELSE tasks.detail END,
          category = excluded.category,
          status = excluded.status,
          priority = excluded.priority,
          executor = excluded.executor,
          strategy = COALESCE(excluded.strategy, tasks.strategy),
          project = COALESCE(excluded.project, tasks.project),
          thread_ref = COALESCE(excluded.thread_ref, tasks.thread_ref),
          due_at_ms = COALESCE(excluded.due_at_ms, tasks.due_at_ms),
          ring = excluded.ring,
          updated_at_ms = excluded.updated_at_ms,
          closed_at_ms = excluded.closed_at_ms
        `
      )
      .run(
        id,
        input.title.trim(),
        (input.detail ?? "").trim(),
        (input.category ?? "general").trim(),
        status,
        input.priority ?? "p2",
        input.executor ?? "human",
        input.strategy ?? null,
        input.project ?? null,
        input.chatId ?? null,
        input.threadRef ?? null,
        sourceRef ?? null,
        dedupeKey ?? null,
        input.ring,
        input.dueAtMs ?? null,
        JSON.stringify(input.artifacts ?? {}),
        now,
        now,
        closedAtMs
      );

    if ((status === "done" || status === "cancelled") && dedupeKey) {
      this.writeTombstone(`dedupe:${dedupeKey}`, status, id, "created_closed");
    }

    return { task: this.getUnchecked(id) };
  }

  update(
    id: string,
    patch: {
      status?: TaskStatus;
      priority?: TaskPriority;
      executor?: TaskExecutor;
      strategy?: string;
      detail?: string;
      threadRef?: string;
      artifactsMerge?: Record<string, unknown>;
      logEntry?: Omit<TaskRunEntry, "tsMs">;
      closeReason?: string;
    }
  ): TaskRecord | null {
    const cur = this.getUnchecked(id);
    if (!cur) return null;
    const now = Date.now();
    const nextStatus = patch.status ?? cur.status;
    const isTerminal = nextStatus === "done" || nextStatus === "cancelled";
    const closedAtMs = isTerminal ? (cur.closedAtMs ?? now) : null;
    const artifacts = patch.artifactsMerge ? { ...cur.artifacts, ...patch.artifactsMerge } : cur.artifacts;
    const runLog = patch.logEntry
      ? [...cur.runLog.slice(-49), { tsMs: now, ...patch.logEntry }]
      : cur.runLog;

    this.db
      .prepare(
        `
        UPDATE tasks
        SET status = ?, priority = ?, executor = ?, strategy = ?, detail = ?, thread_ref = ?,
            artifacts_json = ?, run_log_json = ?, updated_at_ms = ?, closed_at_ms = ?
        WHERE id = ?
        `
      )
      .run(
        nextStatus,
        patch.priority ?? cur.priority,
        patch.executor ?? cur.executor,
        patch.strategy ?? cur.strategy ?? null,
        patch.detail ?? cur.detail,
        patch.threadRef ?? cur.threadRef ?? null,
        JSON.stringify(artifacts),
        JSON.stringify(runLog),
        now,
        closedAtMs,
        id
      );

    if (isTerminal) {
      const key = cur.dedupeKey ? `dedupe:${cur.dedupeKey}` : `id:${cur.id}`;
      this.writeTombstone(key, nextStatus, cur.id, patch.closeReason);
    } else if (cur.dedupeKey) {
      this.db.prepare("DELETE FROM task_tombstones WHERE tombstone_key = ?").run(`dedupe:${cur.dedupeKey}`);
    }

    return this.getUnchecked(id);
  }

  get(id: string, scope: AccessScope): TaskRecord | null {
    const acl = buildRingWhereClause(scope);
    const row = this.db
      .prepare(`SELECT * FROM tasks WHERE id = ? AND ${acl.sql}`)
      .get(id, ...acl.params) as Record<string, unknown> | undefined;
    return row ? rowToTask(row) : null;
  }

  /** Finds active tasks bound to a chat thread (used for real-time thread wakeup). */
  findActiveByThreadRef(threadRef: string): TaskRecord[] {
    if (!threadRef.trim()) return [];
    const rows = this.db
      .prepare(
        `
        SELECT * FROM tasks
        WHERE thread_ref = ? AND status NOT IN ('done', 'cancelled')
        ORDER BY updated_at_ms DESC
        `
      )
      .all(threadRef.trim()) as Array<Record<string, unknown>>;
    return rows.map(rowToTask);
  }

  /** Internal helper for task reconciliation & progress logging (optionally scoped to one chatId). */
  listActiveInternal(filter: { chatId?: string; limit?: number } = {}): TaskRecord[] {
    const limit = Math.max(1, Math.min(200, filter.limit ?? 50));
    if (filter.chatId) {
      const rows = this.db
        .prepare(
          `
          SELECT * FROM tasks
          WHERE chat_id = ? AND status NOT IN ('done', 'cancelled')
          ORDER BY updated_at_ms DESC
          LIMIT ?
          `
        )
        .all(filter.chatId, limit) as Array<Record<string, unknown>>;
      return rows.map(rowToTask);
    }
    const rows = this.db
      .prepare(
        `
        SELECT * FROM tasks
        WHERE status NOT IN ('done', 'cancelled')
        ORDER BY updated_at_ms DESC
        LIMIT ?
        `
      )
      .all(limit) as Array<Record<string, unknown>>;
    return rows.map(rowToTask);
  }

  list(
    filter: {
      status?: TaskStatus | TaskStatus[];
      executor?: TaskExecutor;
      category?: string;
      project?: string;
      chatId?: string;
      limit?: number;
    } = {},
    scope: AccessScope
  ): TaskRecord[] {
    const acl = buildRingWhereClause(scope);
    const clauses: string[] = [acl.sql];
    const params: (string | number)[] = [...acl.params];

    if (filter.status) {
      const list = Array.isArray(filter.status) ? filter.status : [filter.status];
      clauses.push(`status IN (${list.map(() => "?").join(", ")})`);
      params.push(...list);
    }
    if (filter.executor) {
      clauses.push("executor = ?");
      params.push(filter.executor);
    }
    if (filter.category) {
      clauses.push("category = ?");
      params.push(filter.category);
    }
    if (filter.project) {
      clauses.push("project = ?");
      params.push(filter.project);
    }
    if (filter.chatId) {
      clauses.push("chat_id = ?");
      params.push(filter.chatId);
    }

    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const rows = this.db
      .prepare(
        `
        SELECT * FROM tasks
        WHERE ${clauses.join(" AND ")}
        ORDER BY
          CASE priority WHEN 'p0' THEN 0 WHEN 'p1' THEN 1 WHEN 'p2' THEN 2 ELSE 3 END ASC,
          CASE WHEN due_at_ms IS NULL THEN 1 ELSE 0 END ASC,
          due_at_ms ASC,
          created_at_ms ASC
        LIMIT ?
        `
      )
      .all(...params, limit) as Array<Record<string, unknown>>;
    return rows.map(rowToTask);
  }

  /** Internal helper for the TaskRunner scheduler (unscoped owner runtime). */
  getByIdInternal(id: string): TaskRecord | null {
    return this.getUnchecked(id);
  }

  listNextOpenInternal(limit = 10): TaskRecord[] {
    const rows = this.db
      .prepare(
        `
        SELECT * FROM tasks
        WHERE status = 'open'
        ORDER BY
          CASE priority WHEN 'p0' THEN 0 WHEN 'p1' THEN 1 WHEN 'p2' THEN 2 ELSE 3 END ASC,
          created_at_ms ASC
        LIMIT ?
        `
      )
      .all(limit) as Array<Record<string, unknown>>;
    return rows.map(rowToTask);
  }

  countByStatus(): Record<string, number> {
    const rows = this.db
      .prepare("SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status")
      .all() as Array<{ status: string; cnt: number }>;
    const out: Record<string, number> = {};
    for (const r of rows) out[String(r.status)] = Number(r.cnt ?? 0);
    return out;
  }

  countTombstones(): number {
    const r = this.db.prepare("SELECT COUNT(*) AS cnt FROM task_tombstones").get() as { cnt: number };
    return Number(r?.cnt ?? 0);
  }

  private hasTombstone(key: string): boolean {
    const row = this.db
      .prepare("SELECT tombstone_key FROM task_tombstones WHERE tombstone_key = ?")
      .get(key) as { tombstone_key?: string } | undefined;
    return Boolean(row?.tombstone_key);
  }

  private writeTombstone(key: string, kind: string, taskId?: string, reason?: string): void {
    this.db
      .prepare(
        `
        INSERT INTO task_tombstones (tombstone_key, kind, task_id, reason, created_at_ms)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(tombstone_key) DO UPDATE SET
          kind = excluded.kind,
          task_id = excluded.task_id,
          reason = excluded.reason,
          created_at_ms = excluded.created_at_ms
        `
      )
      .run(key, kind, taskId ?? null, reason ?? null, Date.now());
  }

  private getUnchecked(id: string): TaskRecord | null {
    const row = this.db.prepare("SELECT * FROM tasks WHERE id = ?").get(id) as Record<string, unknown> | undefined;
    return row ? rowToTask(row) : null;
  }
}

function safeJson<T>(raw: unknown, fallback: T): T {
  if (typeof raw !== "string" || !raw) return fallback;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return fallback;
  }
}

function rowToTask(r: Record<string, unknown>): TaskRecord {
  return {
    id: String(r.id ?? ""),
    title: String(r.title ?? ""),
    detail: String(r.detail ?? ""),
    category: String(r.category ?? "general"),
    status: String(r.status ?? "open") as TaskStatus,
    priority: String(r.priority ?? "p2") as TaskPriority,
    executor: String(r.executor ?? "human") as TaskExecutor,
    strategy: r.strategy ? String(r.strategy) : undefined,
    project: r.project ? String(r.project) : undefined,
    chatId: r.chat_id ? String(r.chat_id) : undefined,
    threadRef: r.thread_ref ? String(r.thread_ref) : undefined,
    sourceRef: r.source_ref ? String(r.source_ref) : undefined,
    dedupeKey: r.dedupe_key ? String(r.dedupe_key) : undefined,
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    dueAtMs: r.due_at_ms !== null && r.due_at_ms !== undefined ? Number(r.due_at_ms) : undefined,
    artifacts: safeJson<Record<string, unknown>>(r.artifacts_json, {}),
    runLog: safeJson<TaskRunEntry[]>(r.run_log_json, []),
    createdAtMs: Number(r.created_at_ms ?? 0),
    updatedAtMs: Number(r.updated_at_ms ?? 0),
    closedAtMs: r.closed_at_ms !== null && r.closed_at_ms !== undefined ? Number(r.closed_at_ms) : undefined,
  };
}
