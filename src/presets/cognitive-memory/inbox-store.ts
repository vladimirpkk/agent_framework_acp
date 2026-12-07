import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import {
  assertValidRing,
  buildRingWhereClause,
  type AccessScope,
  type VisibilityRing,
} from "./security.js";

// -------------------- Block 4: Persistent Human Inbox / Intervention Tray (1 table) --------------------

export type InboxKind =
  | "merge_ready"
  | "task_handoff"
  | "ask_decision"
  | "memory_conflict"
  | "ring_promote"
  | "escalation_fallback"
  | "custom";

export type InboxStatus = "pending" | "resolved" | "dismissed" | "expired";

export interface InboxOption {
  id: string;
  label: string;
}

export interface InboxItem {
  id: string;
  kind: InboxKind;
  title: string;
  summary: string;
  options: InboxOption[];
  status: InboxStatus;
  /** Optional parent work Task ID (never duplicates or inflates the Tasks table). */
  parentTaskId?: string;
  traceId?: string;
  chatId?: string;
  ring: VisibilityRing;
  payload: Record<string, unknown>;
  resolution?: {
    chosenOptionId?: string;
    note?: string;
    respondedBy?: string;
  };
  createdAtMs: number;
  resolvedAtMs?: number;
}

export interface CreateInboxInput {
  id?: string;
  kind: InboxKind;
  title: string;
  summary: string;
  options?: InboxOption[];
  parentTaskId?: string;
  traceId?: string;
  chatId?: string;
  ring?: VisibilityRing;
  payload?: Record<string, unknown>;
}

export type InboxResolvedListener = (item: InboxItem) => void | Promise<void>;

/**
 * Persistent async Intervention Inbox (`inbox_items`).
 * Separate from work `tasks`: survives restarts and multi-hour delays (e.g. waiting
 * for Owner to Merge an approved MR or arbitrate a memory conflict).
 */
export class InboxStore {
  private readonly db: DatabaseSync;
  private readonly ownsDb: boolean;
  private readonly listeners = new Set<InboxResolvedListener>();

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

  onResolved(listener: InboxResolvedListener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  private initSchema(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS inbox_items (
        id TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        title TEXT NOT NULL,
        summary TEXT NOT NULL DEFAULT '',
        options_json TEXT NOT NULL DEFAULT '[]',
        status TEXT NOT NULL DEFAULT 'pending',
        parent_task_id TEXT,
        trace_id TEXT,
        chat_id TEXT,
        ring TEXT NOT NULL DEFAULT 'owner_private',
        payload_json TEXT NOT NULL DEFAULT '{}',
        resolution_json TEXT,
        created_at_ms INTEGER NOT NULL,
        resolved_at_ms INTEGER
      );
      CREATE INDEX IF NOT EXISTS idx_inbox_status_ts ON inbox_items(status, created_at_ms DESC);
      CREATE INDEX IF NOT EXISTS idx_inbox_parent_task ON inbox_items(parent_task_id);
    `);
  }

  create(input: CreateInboxInput): InboxItem {
    const ring = assertValidRing(input.ring ?? "owner_private");
    const id = input.id ?? `inb_${randomUUID().slice(0, 12)}`;
    const now = Date.now();
    this.db
      .prepare(
        `
        INSERT INTO inbox_items (
          id, kind, title, summary, options_json, status, parent_task_id,
          trace_id, chat_id, ring, payload_json, resolution_json, created_at_ms, resolved_at_ms
        ) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?, NULL, ?, NULL)
        `
      )
      .run(
        id,
        input.kind,
        input.title.trim(),
        input.summary.trim(),
        JSON.stringify(input.options ?? []),
        input.parentTaskId ?? null,
        input.traceId ?? null,
        input.chatId ?? null,
        ring,
        JSON.stringify(input.payload ?? {}),
        now
      );
    return this.getUnchecked(id)!;
  }

  async resolve(
    id: string,
    resolution: { chosenOptionId?: string; note?: string; respondedBy?: string }
  ): Promise<InboxItem | null> {
    const cur = this.getUnchecked(id);
    if (!cur || cur.status !== "pending") return null;
    const now = Date.now();
    this.db
      .prepare(
        `
        UPDATE inbox_items
        SET status = 'resolved', resolution_json = ?, resolved_at_ms = ?
        WHERE id = ? AND status = 'pending'
        `
      )
      .run(JSON.stringify(resolution), now, id);
    const updated = this.getUnchecked(id);
    if (updated) {
      for (const fn of this.listeners) {
        await fn(updated);
      }
    }
    return updated;
  }

  dismiss(id: string, note?: string): InboxItem | null {
    const cur = this.getUnchecked(id);
    if (!cur || cur.status !== "pending") return null;
    const now = Date.now();
    this.db
      .prepare(
        `
        UPDATE inbox_items
        SET status = 'dismissed', resolution_json = ?, resolved_at_ms = ?
        WHERE id = ? AND status = 'pending'
        `
      )
      .run(JSON.stringify({ note: note ?? "dismissed" }), now, id);
    return this.getUnchecked(id);
  }

  /** Enriches a pending Inbox item in place (e.g. merging duplicate task progress without re-notifying). */
  updatePending(
    id: string,
    patch: { title?: string; summary?: string; payload?: Record<string, unknown> }
  ): InboxItem | null {
    const cur = this.getUnchecked(id);
    if (!cur || cur.status !== "pending") return null;
    this.db
      .prepare(
        `
        UPDATE inbox_items
        SET title = ?, summary = ?, payload_json = ?
        WHERE id = ? AND status = 'pending'
        `
      )
      .run(
        patch.title ?? cur.title,
        patch.summary ?? cur.summary,
        JSON.stringify(patch.payload ?? cur.payload),
        id
      );
    return this.getUnchecked(id);
  }

  /** Internal helper listing pending Inbox items for deduplication/reconciliation. */
  listPendingInternal(filter: { chatId?: string; kind?: InboxKind; limit?: number } = {}): InboxItem[] {
    const clauses: string[] = ["status = 'pending'"];
    const params: (string | number)[] = [];
    if (filter.chatId) {
      clauses.push("chat_id = ?");
      params.push(filter.chatId);
    }
    if (filter.kind) {
      clauses.push("kind = ?");
      params.push(filter.kind);
    }
    const limit = Math.max(1, Math.min(200, filter.limit ?? 50));
    const rows = this.db
      .prepare(
        `SELECT * FROM inbox_items WHERE ${clauses.join(" AND ")} ORDER BY created_at_ms DESC LIMIT ?`
      )
      .all(...params, limit) as Array<Record<string, unknown>>;
    return rows.map(rowToInbox);
  }

  get(id: string, scope: AccessScope): InboxItem | null {
    const acl = buildRingWhereClause(scope);
    const row = this.db
      .prepare(`SELECT * FROM inbox_items WHERE id = ? AND ${acl.sql}`)
      .get(id, ...acl.params) as Record<string, unknown> | undefined;
    return row ? rowToInbox(row) : null;
  }

  list(
    filter: {
      status?: InboxStatus | InboxStatus[];
      kind?: InboxKind;
      parentTaskId?: string;
      limit?: number;
    } = {},
    scope: AccessScope
  ): InboxItem[] {
    const acl = buildRingWhereClause(scope);
    const clauses: string[] = [acl.sql];
    const params: (string | number)[] = [...acl.params];

    if (filter.status) {
      const list = Array.isArray(filter.status) ? filter.status : [filter.status];
      clauses.push(`status IN (${list.map(() => "?").join(", ")})`);
      params.push(...list);
    }
    if (filter.kind) {
      clauses.push("kind = ?");
      params.push(filter.kind);
    }
    if (filter.parentTaskId) {
      clauses.push("parent_task_id = ?");
      params.push(filter.parentTaskId);
    }

    const limit = Math.max(1, Math.min(500, filter.limit ?? 100));
    const rows = this.db
      .prepare(
        `SELECT * FROM inbox_items WHERE ${clauses.join(" AND ")} ORDER BY created_at_ms DESC LIMIT ?`
      )
      .all(...params, limit) as Array<Record<string, unknown>>;
    return rows.map(rowToInbox);
  }

  countByStatus(): Record<string, number> {
    const rows = this.db
      .prepare("SELECT status, COUNT(*) AS cnt FROM inbox_items GROUP BY status")
      .all() as Array<{ status: string; cnt: number }>;
    const out: Record<string, number> = {};
    for (const r of rows) out[String(r.status)] = Number(r.cnt ?? 0);
    return out;
  }

  private getUnchecked(id: string): InboxItem | null {
    const row = this.db
      .prepare("SELECT * FROM inbox_items WHERE id = ?")
      .get(id) as Record<string, unknown> | undefined;
    return row ? rowToInbox(row) : null;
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

function rowToInbox(r: Record<string, unknown>): InboxItem {
  return {
    id: String(r.id ?? ""),
    kind: String(r.kind ?? "custom") as InboxKind,
    title: String(r.title ?? ""),
    summary: String(r.summary ?? ""),
    options: safeJson<InboxOption[]>(r.options_json, []),
    status: String(r.status ?? "pending") as InboxStatus,
    parentTaskId: r.parent_task_id ? String(r.parent_task_id) : undefined,
    traceId: r.trace_id ? String(r.trace_id) : undefined,
    chatId: r.chat_id ? String(r.chat_id) : undefined,
    ring: String(r.ring ?? "owner_private") as VisibilityRing,
    payload: safeJson<Record<string, unknown>>(r.payload_json, {}),
    resolution: r.resolution_json
      ? safeJson<InboxItem["resolution"]>(r.resolution_json, undefined)
      : undefined,
    createdAtMs: Number(r.created_at_ms ?? 0),
    resolvedAtMs: r.resolved_at_ms !== null && r.resolved_at_ms !== undefined ? Number(r.resolved_at_ms) : undefined,
  };
}
